import {
  fromBinary,
  fromJson,
  toBinary,
  toJson,
  type DescMessage,
  type JsonValue,
} from '@bufbuild/protobuf';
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
export * as common from './gen/opentelemetry/proto/common/v1/common_pb.js';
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
    else if (field.fieldKind === 'list' && field.listKind === 'message') {
      if (!Array.isArray(item)) throw new Error('Expected repeated ' + key);
      out[key] = item.map((entry) => convertJson(field.message, entry, reading, depth + 1));
    } else if (key === 'traceId' || key === 'spanId' || key === 'parentSpanId') {
      if (typeof item !== 'string' || (reading && (item.length % 2 || /[^a-fA-F0-9]/.test(item))))
        throw new Error('Expected hexadecimal ' + key);
      out[key] = reading
        ? Buffer.from(item, 'hex').toString('base64')
        : Buffer.from(item, 'base64').toString('hex');
    } else {
      if (field.fieldKind === 'enum' && typeof item !== 'number')
        throw new Error('Expected numeric ' + key);
      out[key] = item;
    }
  }
  return out;
}

function readJson(bytes: Uint8Array | string) {
  // Node exposes the source token to preserve unquoted 64-bit timestamps.
  return JSON.parse(
    typeof bytes === 'string' ? bytes : utf8.decode(bytes),
    (_key, value, ctx?: { source?: string }) =>
      typeof value === 'number' &&
      Number.isInteger(value) &&
      !Number.isSafeInteger(value) &&
      ctx?.source &&
      /^-?\d+$/.test(ctx.source)
        ? ctx.source
        : value,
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
    ? Buffer.from(JSON.stringify(batchJson(batch)))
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
      : fromJson(schema, readJson(bytes), { ignoreUnknownFields: true });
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
