import { credentials } from '@grpc/grpc-js';
import { jsonTraceSerializer } from './trace-json.js';
import { grpcExporter } from './grpc.js';
import { httpExporter } from './sinks.js';
import { integer, type createExporter, type Sink } from './pipeline.js';
import { signals, type Signal } from './protocol.js';

export type Environment = Readonly<Record<string, string | undefined>>;
export function pairs(text: string | undefined): Record<string, string> {
  const result: Record<string, string> = Object.create(null);
  for (const item of text?.split(',') ?? []) {
    if (!item.trim()) continue;
    const index = item.indexOf('=');
    if (index < 1 || !item.slice(0, index).trim())
      throw new Error('Expected comma-separated key=value pairs');
    result[item.slice(0, index).trim()] = decodeURIComponent(item.slice(index + 1).trim());
  }
  return result;
}

export type Protocol = 'http/protobuf' | 'http/json' | 'grpc';
export interface ExportOptions {
  endpoint?: string;
  protocol?: Protocol;
  headers?: Record<string, string>;
  gzip?: boolean;
  timeoutMs?: number;
  maxAttempts?: number;
}

export function configuredSink(
  options: ExportOptions,
  env: Environment,
  enabled: (signal: Signal) => boolean = () => true,
) {
  const exporters = new Map<Signal, ReturnType<typeof createExporter>>();
  const controller = new AbortController();
  const cleanup: (() => void)[] = [];
  const close = () => {
    if (controller.signal.aborted) return;
    controller.abort();
    for (const stop of cleanup) stop();
  };
  try {
    for (const signal of signals) {
      if (!enabled(signal)) continue;
      const prefix = 'OTEL_EXPORTER_OTLP_' + signal.toUpperCase() + '_';
      const lookup = (name: string) => env[prefix + name] || env['OTEL_EXPORTER_OTLP_' + name];
      const protocol = options.protocol ?? (lookup('PROTOCOL') || 'http/protobuf');
      const override = options.endpoint === undefined ? env[prefix + 'ENDPOINT'] : undefined;
      const endpoint = options.endpoint ?? (override || env.OTEL_EXPORTER_OTLP_ENDPOINT);
      const compression = lookup('COMPRESSION');
      if (options.gzip === undefined && compression && !['gzip', 'none'].includes(compression))
        throw new Error('Expected gzip or none for OTLP compression');
      const common = {
        headers: options.headers ?? pairs(lookup('HEADERS')),
        timeoutMs: integer('timeoutMs', options.timeoutMs ?? Number(lookup('TIMEOUT') || 10000)),
        maxAttempts: options.maxAttempts ?? 3,
        gzip: options.gzip ?? compression === 'gzip',
      };
      if (protocol === 'grpc') {
        const target = endpoint || 'http://localhost:4317';
        const url = new URL(
          target.includes('://')
            ? target
            : (lookup('INSECURE') === 'true' ? 'http://' : 'https://') + target,
        );
        if (
          !['http:', 'https:'].includes(url.protocol) ||
          url.pathname !== '/' ||
          url.username ||
          url.password ||
          url.search ||
          url.hash
        )
          throw new Error('Expected a gRPC endpoint with host and port');
        const secure = url.protocol === 'https:';
        const exporter = grpcExporter({
          ...common,
          address: url.hostname + ':' + (url.port || (secure ? 443 : 80)),
          credentials: secure ? credentials.createSsl() : credentials.createInsecure(),
        });
        exporters.set(signal, exporter);
        cleanup.push(exporter.close);
      } else if (protocol === 'http/protobuf' || protocol === 'http/json') {
        exporters.set(
          signal,
          httpExporter({
            ...common,
            signal: controller.signal,
            encoding: protocol === 'http/json' ? 'json' : 'protobuf',
            endpoint: endpoint || 'http://localhost:4318',
            urls: override ? { [signal]: override } : {},
          }),
        );
      } else throw new Error('Unknown OTLP protocol ' + protocol);
    }
  } catch (error) {
    close();
    throw error;
  }
  const write: Sink = (batch) => exporters.get(batch.signal)!.write(batch);
  const traceSerializer =
    exporters.get('traces')?.encoding === 'json' ? jsonTraceSerializer : undefined;
  const writeSerialized = (signal: Signal, bytes: Uint8Array, abort?: AbortSignal) =>
    exporters
      .get(signal)!
      .writeSerialized(
        signal,
        bytes,
        abort,
        signal === 'traces' && traceSerializer ? 'json' : 'protobuf',
      );
  return { write, writeSerialized, traceSerializer, close };
}
