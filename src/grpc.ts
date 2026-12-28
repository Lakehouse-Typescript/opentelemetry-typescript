import { fromBinary } from '@bufbuild/protobuf';
import { BinaryReader } from '@bufbuild/protobuf/wire';
import { AnySchema, DurationSchema } from '@bufbuild/protobuf/wkt';
import {
  Client,
  credentials,
  Metadata,
  status,
  type ChannelCredentials,
  type ServiceError,
} from '@grpc/grpc-js';
import { setTimeout as delay } from 'node:timers/promises';
import { decodeResponse, services } from './protocol.js';
import { createExporter, integer } from './pipeline.js';
import { DeliveryError } from './sinks.js';

export interface GrpcExporterOptions {
  address?: string;
  credentials?: ChannelCredentials;
  headers?: Record<string, string>;
  timeoutMs?: number;
  /** Cancel active calls, retry waits and future writes. */
  signal?: AbortSignal;
  maxAttempts?: number;
  maxResponseBytes?: number;
  gzip?: boolean;
}

const retryable = new Set([
  status.CANCELLED,
  status.DEADLINE_EXCEEDED,
  status.ABORTED,
  status.OUT_OF_RANGE,
  status.UNAVAILABLE,
  status.DATA_LOSS,
]);
// google.rpc.Status.details contains Any messages. RetryInfo.retry_delay is a Duration.
function* messageFields(bytes: Uint8Array, number: number) {
  const reader = new BinaryReader(bytes);
  while (reader.pos < reader.len) {
    const [field, wire] = reader.tag();
    if (field === number && wire === 2) yield reader.bytes();
    else reader.skip(wire, field);
  }
}

function retryAfter(error: ServiceError): number | undefined {
  const trailer = error.metadata?.get('grpc-status-details-bin')[0];
  if (!Buffer.isBuffer(trailer)) return;
  try {
    for (const detail of messageFields(trailer, 3)) {
      const any = fromBinary(AnySchema, detail);
      if (!any.typeUrl.endsWith('/google.rpc.RetryInfo')) continue;
      for (const bytes of messageFields(any.value, 1)) {
        const { seconds, nanos } = fromBinary(DurationSchema, bytes);
        if (seconds >= 0n && nanos >= 0 && nanos < 1e9)
          return Number(seconds) * 1000 + Math.ceil(nanos / 1e6);
      }
    }
  } catch {
    /* Fall back to the gRPC status if the optional details are malformed. */
  }
  return undefined;
}

export function grpcSink(options: GrpcExporterOptions = {}) {
  const { write, close } = grpcExporter(options);
  return { write, close };
}

export function grpcExporter(options: GrpcExporterOptions) {
  const metadata = new Metadata();
  for (const [key, value] of Object.entries(options.headers ?? {})) metadata.set(key, value);
  const timeoutMs = integer('timeoutMs', options.timeoutMs ?? 10000);
  const attempts = integer('maxAttempts', options.maxAttempts ?? 3, 1, 20);
  const client = new Client(
    options.address ?? 'localhost:4317',
    options.credentials ?? credentials.createInsecure(),
    {
      'grpc.max_receive_message_length': integer(
        'maxResponseBytes',
        options.maxResponseBytes ?? 4 * 1024 * 1024,
      ),
      'grpc.default_compression_algorithm': options.gzip ? 2 : 0,
      'grpc.enable_retries': 0,
    },
  );
  const identity = (bytes: Buffer) => bytes;
  const controller = new AbortController();
  const lifetime = options.signal
    ? AbortSignal.any([controller.signal, options.signal])
    : controller.signal;
  const exporter = createExporter('protobuf', async (signal, bytes, abort) => {
    const cancelled = AbortSignal.any(abort ? [lifetime, abort] : [lifetime]);
    const path = '/' + services[signal].typeName + '/Export';
    const deadline = Date.now() + timeoutMs;
    for (let attempt = 1; ; attempt++) {
      cancelled.throwIfAborted();
      try {
        const result = await new Promise<Buffer>((resolve, reject) => {
          const call = client.makeUnaryRequest(
            path,
            identity,
            identity,
            bytes,
            metadata,
            { deadline },
            (err, data) => {
              cancelled.removeEventListener('abort', cancel);
              if (err) reject(err);
              else resolve(data!);
            },
          );
          const cancel = () => call.cancel();
          cancelled.addEventListener('abort', cancel, { once: true });
        });
        cancelled.throwIfAborted();
        return decodeResponse(signal, result, 'protobuf');
      } catch (cause) {
        cancelled.throwIfAborted();
        const code = (cause as ServiceError).code;
        const retryAfterMs = retryAfter(cause as ServiceError);
        const retry =
          retryable.has(code) || (code === status.RESOURCE_EXHAUSTED && retryAfterMs !== undefined);
        const wait =
          retryAfterMs ??
          Math.round(Math.min(5000, 200 * 2 ** (attempt - 1)) * (0.8 + Math.random() * 0.4));
        if (!retry || attempt >= attempts || Date.now() + wait >= deadline)
          throw new DeliveryError('OTLP gRPC export failed', retry, retryAfterMs, { cause });
        await delay(wait, undefined, { signal: cancelled }).catch((error) => {
          cancelled.throwIfAborted();
          throw error;
        });
      }
    }
  });
  function close() {
    if (controller.signal.aborted) return;
    controller.abort();
    client.close();
  }
  return { ...exporter, close };
}
