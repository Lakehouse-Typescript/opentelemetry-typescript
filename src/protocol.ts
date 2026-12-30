import {
  create,
  fromBinary,
  fromJson,
  ScalarType,
  toBinary,
  toJson,
  type DescMessage,
  type JsonValue,
  type MessageInitShape,
} from '@bufbuild/protobuf';
import * as common from './gen/opentelemetry/proto/common/v1/common_pb.js';
import { stringifyOtlp } from './otlp-json.js';
import { BinaryWriter } from '@bufbuild/protobuf/wire';
import {
  TraceService,
  type ExportTraceServiceRequest,
} from './gen/opentelemetry/proto/collector/trace/v1/trace_service_pb.js';
import {
  MetricsService,
  type ExportMetricsServiceRequest,
} from './gen/opentelemetry/proto/collector/metrics/v1/metrics_service_pb.js';
import {
  LogsService,
  type ExportLogsServiceRequest,
} from './gen/opentelemetry/proto/collector/logs/v1/logs_service_pb.js';

export * as traces from './gen/opentelemetry/proto/trace/v1/trace_pb.js';
export * as metrics from './gen/opentelemetry/proto/metrics/v1/metrics_pb.js';
export * as logs from './gen/opentelemetry/proto/logs/v1/logs_pb.js';
export { common };
export * as resource from './gen/opentelemetry/proto/resource/v1/resource_pb.js';

export const services = {
  traces: TraceService,
  metrics: MetricsService,
  logs: LogsService,
} as const;
export type Signal = keyof typeof services;
export const signals = Object.keys(services) as Signal[];
export const contentTypes = {
  json: 'application/json',
  protobuf: 'application/x-protobuf',
} as const;
export type Encoding = keyof typeof contentTypes;
export type Requests = {
  traces: ExportTraceServiceRequest;
  metrics: ExportMetricsServiceRequest;
  logs: ExportLogsServiceRequest;
};
export type Batch<S extends Signal = Signal> = { [K in S]: { signal: K; request: Requests[K] } }[S];
export type ExportResult = { rejected: number; message: string };
const rejectedFields = {
  traces: 'rejectedSpans',
  metrics: 'rejectedDataPoints',
  logs: 'rejectedLogRecords',
};
const utf8 = new TextDecoder('utf-8', { fatal: true });

const integerTypes = new Set([
  ScalarType.INT32,
  ScalarType.UINT32,
  ScalarType.FIXED32,
  ScalarType.SFIXED32,
  ScalarType.SINT32,
  ScalarType.INT64,
  ScalarType.UINT64,
  ScalarType.FIXED64,
  ScalarType.SFIXED64,
  ScalarType.SINT64,
]);
const sources = Symbol('number sources');
type WithSources = { [sources]?: Record<string, string> };

// Move the decimal point exactly, then let Protobuf enforce the field's signedness and range.
function integerJson(value: JsonValue, parent: object, key: string | number): JsonValue {
  const token = (parent as WithSources)[sources]?.[key] ?? value;
  if (typeof token !== 'string' || /^-?\d{1,20}$/.test(token)) return token;
  const parts = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(token);
  if (!parts) throw new Error('Expected a decimal integer');
  const [, sign, whole, fraction = '', exponent = '0'] = parts;
  const digits = (whole + fraction).replace(/^0+/, '');
  if (!digits) return '0';
  const length = digits.length + Number(exponent) - fraction.length;
  if (length < 1 || length > 20 || /[1-9]/.test(digits.slice(length)))
    throw new Error('Expected an in-range integer');
  return sign + digits.slice(0, length).padEnd(length, '0');
}

// Walk only schema fields. A future extension may have a different interpretation of traceId.
function convertJson(
  schema: DescMessage,
  value: JsonValue,
  reading: boolean,
  depth = 0,
): JsonValue {
  if (depth > 100) throw new Error('OTLP message nesting exceeds 100');
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new Error('Expected an OTLP message');
  const out: Record<string, JsonValue> = Object.create(null);
  for (const field of schema.fields) {
    const key = field.jsonName;
    const item = value[key];
    if (item == null) continue;
    if (field.fieldKind === 'message')
      out[key] = convertJson(field.message, item, reading, depth + 1);
    else if (field.fieldKind === 'list') {
      if (!Array.isArray(item)) throw new Error('Expected repeated ' + key);
      if (field.listKind === 'message')
        out[key] = item.map((entry) => convertJson(field.message, entry, reading, depth + 1));
      else if (reading && field.listKind === 'scalar' && integerTypes.has(field.scalar))
        out[key] = item.map((entry, index) => integerJson(entry, item, index));
      else out[key] = item;
    } else if (key === 'traceId' || key === 'spanId' || key === 'parentSpanId') {
      if (typeof item !== 'string' || (reading && (item.length % 2 || /[^a-fA-F0-9]/.test(item))))
        throw new Error('Expected hexadecimal ' + key);
      out[key] = reading
        ? Buffer.from(item, 'hex').toString('base64')
        : Buffer.from(item, 'base64').toString('hex');
    } else if (reading && field.fieldKind === 'enum') {
      if (typeof item !== 'number') throw new Error('Expected numeric ' + key);
      out[key] = Number(integerJson(item, value, key));
    } else if (reading && field.fieldKind === 'scalar' && integerTypes.has(field.scalar)) {
      out[key] = integerJson(item, value, key);
    } else out[key] = item;
  }
  return out;
}

function readJson(bytes: Uint8Array | string) {
  // Only integer fields need the original token. Preserve the JSON type for every other field.
  return JSON.parse(
    typeof bytes === 'string' ? bytes : utf8.decode(bytes),
    function (this: WithSources, key, value, ctx?: { source?: string }) {
      if (
        typeof value === 'number' &&
        Number.isInteger(value) &&
        ctx?.source &&
        (!Number.isSafeInteger(value) || /[.eE]/.test(ctx.source))
      )
        (this[sources] ??= Object.create(null))[key] = ctx.source;
      return value;
    },
  ) as JsonValue;
}

export function decodeBatch<S extends Signal>(
  signal: S,
  bytes: Uint8Array,
  encoding: Encoding,
): Batch<S> {
  const schema = services[signal].method.export.input;
  const request =
    encoding === 'protobuf'
      ? fromBinary(schema, new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength))
      : fromJson(schema, convertJson(schema, readJson(bytes), true));
  return { signal, request } as Batch<S>;
}

const roots = { traces: 'resourceSpans', metrics: 'resourceMetrics', logs: 'resourceLogs' };

export type BatchInit<S extends Signal> = {
  [K in S]: Required<
    Omit<
      MessageInitShape<(typeof services)[K]['method']['export']['input']>,
      '$unknown' | '$typeName'
    >
  >;
}[S];

/** Construct a signal-specific request from native protobuf values. */
export function createBatch<S extends Signal>(signal: S, init: NoInfer<BatchInit<S>>): Batch<S> {
  if (!Object.hasOwn(roots, signal)) throw new Error('Unknown OTLP signal');
  if (
    !init ||
    !Array.isArray(Reflect.get(init, roots[signal])) ||
    signals.some((other) => other !== signal && Object.hasOwn(init, roots[other]))
  )
    throw new Error('Expected ' + roots[signal] + ' for ' + signal);
  const request = create(services[signal].method.export.input, init);
  return { signal, request } as Batch<S>;
}

export type AttributeValue = string | number | bigint | boolean | Uint8Array;

function scalar(value: AttributeValue): common.AnyValue['value'] {
  switch (typeof value) {
    case 'string':
      return { case: 'stringValue', value };
    case 'boolean':
      return { case: 'boolValue', value };
    case 'number':
      return { case: 'doubleValue', value };
    case 'bigint':
      if (BigInt.asIntN(64, value) !== value)
        throw new RangeError('Expected a signed 64-bit attribute');
      return { case: 'intValue', value };
    default:
      if (value instanceof Uint8Array) return { case: 'bytesValue', value };
      throw new TypeError('Expected a scalar OTLP attribute');
  }
}

/** Map native scalar attributes to OTLP. Use bigint for int64 and number for double. */
export function createAttributes(
  values: Readonly<Record<string, AttributeValue>>,
): common.KeyValue[] {
  return Object.entries(values).map(([key, value]) =>
    create(common.KeyValueSchema, { key, value: { value: scalar(value) } }),
  );
}

/** Read one capture envelope using the same lossless integer handling as the receiver. */
export function decodeJsonLine(text: string): Batch {
  const line = readJson(text);
  if (!line || typeof line !== 'object' || Array.isArray(line))
    throw new Error('Expected a capture envelope');
  const { signal, data } = line;
  if (signal !== 'logs' && signal !== 'metrics' && signal !== 'traces')
    throw new Error('Unknown capture signal');
  if (
    !data ||
    typeof data !== 'object' ||
    Array.isArray(data) ||
    (Object.keys(data).length && !Object.hasOwn(data, roots[signal])) ||
    signals.some((other) => other !== signal && Object.hasOwn(data, roots[other]))
  )
    throw new Error('Capture signal and data disagree');
  const schema = services[signal].method.export.input;
  return { signal, request: fromJson(schema, convertJson(schema, data, true)) } as Batch;
}

export function batchJson(batch: Batch): JsonValue {
  const schema = services[batch.signal].method.export.input;
  return convertJson(schema, toJson(schema, batch.request, { enumAsInteger: true }), false);
}

export function encodeBatch(batch: Batch, encoding: Encoding): Buffer {
  return encoding === 'json'
    ? Buffer.from(stringifyOtlp(batchJson(batch)))
    : Buffer.from(toBinary(services[batch.signal].method.export.input, batch.request));
}

export function encodeResponse(signal: Signal, encoding: Encoding, result?: ExportResult): Buffer {
  const json =
    result && (result.rejected || result.message)
      ? {
          partialSuccess: {
            [rejectedFields[signal]]: String(result.rejected),
            errorMessage: result.message,
          },
        }
      : {};
  if (encoding === 'json') return Buffer.from(JSON.stringify(json));
  const schema = services[signal].method.export.output;
  return Buffer.from(toBinary(schema, fromJson(schema, json)));
}

export function decodeResponse(
  signal: Signal,
  bytes: Uint8Array,
  encoding: Encoding,
): ExportResult {
  const schema = services[signal].method.export.output;
  const response =
    encoding === 'protobuf'
      ? fromBinary(schema, bytes)
      : fromJson(schema, convertJson(schema, readJson(bytes), true));
  const partial = response.partialSuccess;
  if (!partial) return { rejected: 0, message: '' };
  const count =
    'rejectedSpans' in partial
      ? partial.rejectedSpans
      : 'rejectedDataPoints' in partial
        ? partial.rejectedDataPoints
        : partial.rejectedLogRecords;
  if (count < 0n || count > BigInt(Number.MAX_SAFE_INTEGER))
    throw new Error('Invalid OTLP rejection count');
  return { rejected: Number(count), message: partial.errorMessage };
}

// google.rpc.Status uses fields 1 (code) and 2 (message). Details are optional.
export function encodeError(code: number, message: string, encoding: Encoding): Buffer {
  return encoding === 'json'
    ? Buffer.from(JSON.stringify({ code, message }))
    : Buffer.from(new BinaryWriter().uint32(8).int32(code).uint32(18).string(message).finish());
}
