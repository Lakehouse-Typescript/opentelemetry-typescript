import {
  context,
  trace,
  metrics,
  logs,
  propagation,
  ROOT_CONTEXT,
  defaultTextMapGetter,
  defaultTextMapSetter,
  SpanStatusCode,
  type Context,
  type Span,
  type SpanOptions,
  type Attributes,
} from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import {
  CompositePropagator,
  W3CBaggagePropagator,
  W3CTraceContextPropagator,
  ExportResultCode,
  type ExportResult,
} from '@opentelemetry/core';
import { defaultResource, resourceFromAttributes } from '@opentelemetry/resources';
import {
  BatchSpanProcessor,
  TracerProvider,
  ParentBasedSampler,
  AlwaysOffSampler,
  AlwaysOnSampler,
  TraceIdRatioBasedSampler,
  type Sampler,
  type SpanLimits,
} from '@opentelemetry/sdk-trace';
import { LoggerProvider, BatchLogRecordProcessor } from '@opentelemetry/sdk-logs';
import {
  AggregationTemporality,
  InstrumentType,
  MeterProvider,
  PeriodicExportingMetricReader,
  type ViewOptions,
} from '@opentelemetry/sdk-metrics';
import {
  ProtobufLogsSerializer,
  ProtobufMetricsSerializer,
  ProtobufTraceSerializer,
} from '@opentelemetry/otlp-transformer';
import { configuredSink, pairs, type Environment, type ExportOptions } from './config.js';
import { decodeBatch, type Signal, type ExportResult as PartialResult } from './protocol.js';
import { integer, type Sink } from './pipeline.js';

export {
  context,
  trace,
  metrics,
  logs,
  propagation,
  ROOT_CONTEXT,
  SpanStatusCode,
  SpanKind,
  SeverityNumber,
  TraceFlags,
  ValueType,
} from '@opentelemetry/api';
export type { Environment, ExportOptions, Protocol } from './config.js';

export interface TelemetryOptions extends ExportOptions {
  serviceName?: string;
  serviceVersion?: string;
  scope?: string;
  resourceAttributes?: Attributes;
  sink?: Sink;
  env?: Environment;
  registerGlobals?: boolean;
  sampler?: Sampler;
  sampleRatio?: number;
  spanLimits?: SpanLimits;
  views?: ViewOptions[];
  metricIntervalMs?: number;
  metricTemporality?: 'cumulative' | 'delta' | 'lowmemory';
  metricCardinalityLimit?: number;
  batchDelayMs?: number;
  maxQueueSize?: number;
  maxBatchSize?: number;
  /** Concurrent trace batches sent by the built-in OTLP exporters. Defaults to 16. */
  maxConcurrentTraceExports?: number;
  onPartialSuccess?: (signal: Signal, result: PartialResult) => void;
  onError?: (signal: Signal, error: Error) => void;
}

const propagator = new CompositePropagator({
  propagators: [new W3CTraceContextPropagator(), new W3CBaggagePropagator()],
});
export function inject(carrier: Record<string, string> = {}, parent = context.active()) {
  propagator.inject(parent, carrier, defaultTextMapSetter);
  return carrier;
}
export function extract(
  carrier: Record<string, string | string[] | undefined> | Headers,
  parent = ROOT_CONTEXT,
) {
  const values: Record<string, string | string[] | undefined> = Object.create(null);
  if (carrier instanceof Headers)
    carrier.forEach((value, key) => {
      values[key] = value;
    });
  else for (const [key, value] of Object.entries(carrier)) values[key.toLowerCase()] = value;
  return propagator.extract(parent, values, defaultTextMapGetter);
}

// Multiple independent SDKs can share one context manager, including one installed by the host.
let users = 0;
let ownsContext = false;
function retainContext() {
  if (users++ === 0) {
    const manager = new AsyncLocalStorageContextManager().enable();
    ownsContext = context.setGlobalContextManager(manager);
    if (!ownsContext) manager.disable();
  }
  return () => {
    if (--users === 0 && ownsContext) context.disable();
  };
}

function getSampler(options: TelemetryOptions, env: Environment) {
  if (options.sampler) return options.sampler;
  const name =
    options.sampleRatio !== undefined
      ? 'parentbased_traceidratio'
      : env.OTEL_TRACES_SAMPLER || 'parentbased_always_on';
  let root: Sampler;
  switch (name.replace(/^parentbased_/, '')) {
    case 'always_on':
      root = new AlwaysOnSampler();
      break;
    case 'always_off':
      root = new AlwaysOffSampler();
      break;
    case 'traceidratio': {
      const ratio = options.sampleRatio ?? Number(env.OTEL_TRACES_SAMPLER_ARG || 1);
      if (!Number.isFinite(ratio) || ratio < 0 || ratio > 1)
        throw new RangeError('sampleRatio must be between 0 and 1');
      root = new TraceIdRatioBasedSampler(ratio);
      break;
    }
    default:
      throw new Error('Unknown trace sampler ' + name);
  }
  return name.startsWith('parentbased_') ? new ParentBasedSampler({ root }) : root;
}

// The span processor hands off the entire queue at once on flush and shutdown.
// Wait before serialization and hold the slot through all transport retries.
function limitTraceExports<T>(send: (value: T) => Promise<void>, limit: number, timeout: number) {
  const waiting = new Set<() => void>();
  let active = 0;
  return async (value: T) => {
    let deadline: number | undefined;
    if (active < limit) active++;
    else {
      deadline = performance.now() + timeout;
      await new Promise<void>((resolve, reject) => {
        const grant = () => {
          clearTimeout(timer);
          resolve();
        };
        const timer = setTimeout(() => {
          waiting.delete(grant);
          reject(new Error('Trace batch timed out waiting for an export slot'));
        }, timeout);
        waiting.add(grant);
      });
    }
    try {
      if (deadline !== undefined && performance.now() >= deadline)
        throw new Error('Trace batch timed out waiting for an export slot');
      await send(value);
    } finally {
      const next = waiting.values().next().value;
      if (next) {
        waiting.delete(next);
        next();
      } else active--;
    }
  };
}

export function createTelemetry(options: TelemetryOptions = {}) {
  const env = options.env ?? process.env;
  const attrs = { ...pairs(env.OTEL_RESOURCE_ATTRIBUTES), ...options.resourceAttributes };
  const name =
    options.serviceName ??
    (env.OTEL_SERVICE_NAME || attrs['service.name'] || 'unknown_service:node');
  if (typeof name !== 'string' || !name.trim()) throw new Error('Expected a service name');
  attrs['service.name'] = name;
  if (options.serviceVersion) attrs['service.version'] = options.serviceVersion;
  const resource = defaultResource().merge(resourceFromAttributes(attrs));
  const scope = options.scope ?? name;
  const sampler = getSampler(options, env);
  const interval = integer(
    'metricIntervalMs',
    options.metricIntervalMs ?? Number(env.OTEL_METRIC_EXPORT_INTERVAL || 60000),
  );
  const temporality =
    options.metricTemporality ??
    (env.OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE || 'cumulative').toLowerCase();
  if (!['cumulative', 'delta', 'lowmemory'].includes(temporality))
    throw new Error('Expected cumulative, delta or lowmemory metric temporality');
  const cardinality = integer('metricCardinalityLimit', options.metricCardinalityLimit ?? 2000);
  function selectAggregationTemporality(type: InstrumentType) {
    const delta =
      temporality !== 'cumulative' &&
      (type === InstrumentType.COUNTER ||
        type === InstrumentType.HISTOGRAM ||
        (temporality === 'delta' && type === InstrumentType.OBSERVABLE_COUNTER));
    return delta ? AggregationTemporality.DELTA : AggregationTemporality.CUMULATIVE;
  }
  function batchOptions(prefix: 'OTEL_BSP_' | 'OTEL_BLRP_') {
    const maxQueueSize = integer(
      'maxQueueSize',
      options.maxQueueSize ?? Number(env[prefix + 'MAX_QUEUE_SIZE'] || 2048),
    );
    return {
      scheduledDelayMillis: integer(
        'batchDelayMs',
        options.batchDelayMs ?? Number(env[prefix + 'SCHEDULE_DELAY'] || 1000),
      ),
      exportTimeoutMillis: integer(
        'exportTimeoutMs',
        Number(env[prefix + 'EXPORT_TIMEOUT'] || 30000),
      ),
      maxQueueSize,
      maxExportBatchSize: integer(
        'maxBatchSize',
        options.maxBatchSize ??
          Number(env[prefix + 'MAX_EXPORT_BATCH_SIZE'] || Math.min(maxQueueSize, 512)),
        1,
        maxQueueSize,
      ),
    };
  }
  const traceBatch = batchOptions('OTEL_BSP_');
  const logBatch = batchOptions('OTEL_BLRP_');
  const traceConcurrency = integer(
    'maxConcurrentTraceExports',
    options.maxConcurrentTraceExports ?? 16,
  );
  const disabled = env.OTEL_SDK_DISABLED?.toLowerCase() === 'true';
  const enabled = (signal: Signal) =>
    !disabled && env['OTEL_' + signal.toUpperCase() + '_EXPORTER']?.trim().toLowerCase() !== 'none';
  const sink = options.sink;
  const destination = sink || disabled ? undefined : configuredSink(options, env, enabled);
  const write = sink
    ? (signal: Signal, bytes: Uint8Array) => sink(decodeBatch(signal, bytes, 'protobuf'))
    : destination?.writeProtobuf;
  const drains: (() => Promise<void>)[] = [];
  let failure: Error | undefined;

  function exporter<T>(
    signal: Signal,
    serializer: { serializeRequest(value: T): Uint8Array | undefined },
  ) {
    // A processor flushes its own signal between batches. Only the SDK waits for all three.
    const pending = new Set<Promise<void>>();
    async function drain() {
      await Promise.all(pending);
    }
    drains.push(drain);
    async function send(value: T) {
      if (!write) return;
      const bytes = serializer.serializeRequest(value);
      if (!bytes) throw new Error('Failed to serialize OTLP ' + signal);
      const result = await write(signal, bytes);
      if (result && (result.rejected || result.message)) {
        try {
          options.onPartialSuccess?.(signal, result);
        } catch {
          /* The receiver already acknowledged the batch. */
        }
      }
    }
    const dispatch =
      signal === 'traces' && destination
        ? limitTraceExports(send, traceConcurrency, traceBatch.exportTimeoutMillis)
        : send;
    return {
      export(value: T, done: (result: ExportResult) => void) {
        const task = dispatch(value).then(
          () => done({ code: ExportResultCode.SUCCESS }),
          (cause) => {
            const error = cause instanceof Error ? cause : new Error(String(cause));
            failure ??= error;
            done({ code: ExportResultCode.FAILED, error });
            try {
              options.onError?.(signal, error);
            } catch {
              /* Diagnostics stay isolated from export. */
            }
          },
        );
        pending.add(task);
        void task.then(() => pending.delete(task));
      },
      forceFlush: drain,
      shutdown: drain,
    };
  }
  const tracerProvider = new TracerProvider({
    resource,
    sampler: enabled('traces') ? sampler : new AlwaysOffSampler(),
    spanLimits: options.spanLimits ?? {},
    spanProcessors: !enabled('traces')
      ? []
      : [
          new BatchSpanProcessor({
            ...traceBatch,
            exporter: exporter('traces', ProtobufTraceSerializer),
          }),
        ],
  });
  const loggerProvider = new LoggerProvider({
    resource,
    processors: !enabled('logs')
      ? []
      : [
          new BatchLogRecordProcessor({
            ...logBatch,
            exporter: exporter('logs', ProtobufLogsSerializer),
          }),
        ],
  });
  const meterProvider = new MeterProvider({
    resource,
    views: options.views ?? [],
    readers: !enabled('metrics')
      ? []
      : [
          new PeriodicExportingMetricReader({
            exporter: {
              ...exporter('metrics', ProtobufMetricsSerializer),
              selectAggregationTemporality,
            },
            cardinalityLimits: { default: cardinality },
            exportIntervalMillis: interval,
            exportTimeoutMillis: Math.min(
              interval,
              integer('metricTimeout', Number(env.OTEL_METRIC_EXPORT_TIMEOUT || 30000)),
            ),
          }),
        ],
  });
  const tracer = tracerProvider.getTracer(scope, options.serviceVersion);
  const meter = meterProvider.getMeter(scope, options.serviceVersion);
  const logger = loggerProvider.getLogger(scope, options.serviceVersion);
  const cleanup = [retainContext()];
  const providers = [tracerProvider, loggerProvider, meterProvider];
  let closing: Promise<void> | undefined;
  let last = Promise.resolve();
  function lifecycle(method: 'forceFlush' | 'shutdown') {
    const run = last.then(async () => {
      const results = await Promise.allSettled(providers.map((provider) => provider[method]()));
      await Promise.all(drains.map((drain) => drain()));
      const error = failure;
      failure = undefined;
      if (error) throw error;
      for (const result of results) if (result.status === 'rejected') throw result.reason;
    });
    last = run.catch(() => {});
    return run;
  }
  function shutdown() {
    return (closing ??= lifecycle('shutdown').finally(() => {
      for (const release of cleanup.reverse()) release();
      destination?.close();
    }));
  }
  if (options.registerGlobals) {
    const register = (ok: boolean, release: () => void) => {
      if (!ok) {
        for (const rollback of cleanup.splice(0).reverse()) rollback();
        void shutdown().catch(() => {});
        throw new Error('An OpenTelemetry global provider is already registered');
      }
      cleanup.push(release);
    };
    register(trace.setGlobalTracerProvider(tracerProvider), () => trace.disable());
    register(metrics.setGlobalMeterProvider(meterProvider), () => metrics.disable());
    register(logs.setGlobalLoggerProvider(loggerProvider), () => logs.disable());
    register(propagation.setGlobalPropagator(propagator), () => propagation.disable());
  }

  async function withSpan<T>(
    name: string,
    fn: (span: Span) => T | Promise<T>,
    options: SpanOptions = {},
    parent: Context = context.active(),
  ): Promise<T> {
    return tracer.startActiveSpan(name, options, parent, async (span) => {
      try {
        return await fn(span);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        span.recordException(error instanceof Error ? error : message);
        span.setStatus({ code: SpanStatusCode.ERROR, message });
        throw error;
      } finally {
        span.end();
      }
    });
  }
  return {
    tracer,
    meter,
    logger,
    tracerProvider,
    meterProvider,
    loggerProvider,
    withSpan,
    inject,
    extract,
    forceFlush: () => closing ?? lifecycle('forceFlush'),
    shutdown,
    [Symbol.asyncDispose]: shutdown,
  };
}
export type Telemetry = ReturnType<typeof createTelemetry>;
