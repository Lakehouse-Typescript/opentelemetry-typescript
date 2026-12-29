import { appendFile } from 'node:fs/promises';
import { promisify } from 'node:util';
import { gzip } from 'node:zlib';
import { setTimeout as delay } from 'node:timers/promises';
import {
  batchJson,
  contentTypes,
  decodeResponse,
  type Batch,
  type Encoding,
  type Signal,
} from './protocol.js';
import { stringifyOtlp } from './otlp-json.js';
import { createExporter, integer, type Sink } from './pipeline.js';

const compress = promisify(gzip);
export class DeliveryError extends Error {
  constructor(
    message: string,
    readonly retryable: boolean,
    readonly retryAfterMs?: number,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'DeliveryError';
    if (retryAfterMs !== undefined)
      this.retryAfterMs =
        Number.isFinite(retryAfterMs) && retryAfterMs >= 0 ? Math.ceil(retryAfterMs) : undefined;
  }
}

export function memorySink(capacity = 100) {
  integer('capacity', capacity);
  const batches: Batch[] = [];
  const write: Sink = (batch) => {
    if (batches.length === capacity) batches.shift();
    batches.push(structuredClone(batch));
  };
  return {
    batches,
    write,
    clear() {
      batches.length = 0;
    },
  };
}

export function jsonLine(batch: Batch) {
  return stringifyOtlp({ signal: batch.signal, data: batchJson(batch) }) + '\n';
}

export function fileSink(path: string): Sink {
  let tail = Promise.resolve();
  return async (batch) => {
    // Callers can reuse the batch while earlier appends are still pending.
    const line = jsonLine(batch);
    const write = tail.then(() => appendFile(path, line, { mode: 0o600 }));
    tail = write.catch(() => {});
    return write;
  };
}

export interface HttpExporterOptions {
  endpoint?: string;
  /** Each override is a complete URL, including the desired path. */
  urls?: Partial<Record<Signal, string>>;
  encoding?: Encoding;
  headers?: Record<string, string>;
  gzip?: boolean;
  timeoutMs?: number;
  /** Cancel active deliveries, including retry waits, when the exporter shuts down. */
  signal?: AbortSignal;
  maxAttempts?: number;
  maxResponseBytes?: number;
  fetch?: typeof globalThis.fetch;
}

function endpoint(value: string) {
  const url = new URL(value);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.hash)
    throw new Error('Expected an HTTP(S) endpoint with credentials in headers');
  return url;
}

function retryDelay(header: string | null) {
  if (!header) return;
  if (/^\d+$/.test(header)) return Number(header) * 1000;
  const time = Date.parse(header);
  return Number.isFinite(time) ? Math.max(0, time - Date.now()) : undefined;
}

async function readLimited(response: Response, maxBytes: number, signal: AbortSignal) {
  const chunks: Uint8Array[] = [];
  let length = 0;
  if (response.body) {
    const reader = response.body.getReader();
    const cancel = () => {
      void reader.cancel(signal.reason).catch(() => {});
    };
    signal.addEventListener('abort', cancel, { once: true });
    try {
      while (true) {
        const { value, done } = await reader.read();
        signal.throwIfAborted();
        if (done) break;
        length += value.length;
        if (length > maxBytes) {
          cancel();
          throw new DeliveryError('OTLP response exceeds the configured size limit', false);
        }
        chunks.push(value);
      }
    } finally {
      signal.removeEventListener('abort', cancel);
      reader.releaseLock();
    }
  }
  return Buffer.concat(chunks, length);
}

export function httpSink(options: HttpExporterOptions = {}): Sink {
  return httpExporter(options).write;
}

export function httpExporter(options: HttpExporterOptions) {
  const base = endpoint(options.endpoint ?? 'http://localhost:4318');
  const paths = new Map<Signal, URL>();
  for (const signal of ['traces', 'metrics', 'logs'] as const) {
    const url = new URL(base);
    url.pathname = url.pathname.replace(/\/?$/, '/') + 'v1/' + signal;
    const override = options.urls?.[signal];
    paths.set(signal, override ? endpoint(override) : url);
  }
  const encoding = options.encoding ?? 'protobuf';
  const headers = new Headers(options.headers);
  headers.set('content-type', contentTypes[encoding]);
  headers.delete('content-length');
  headers.delete('content-encoding');
  if (options.gzip) headers.set('content-encoding', 'gzip');
  const timeout = integer('timeoutMs', options.timeoutMs ?? 10000);
  const attempts = integer('maxAttempts', options.maxAttempts ?? 3, 1, 20);
  const limit = integer('maxResponseBytes', options.maxResponseBytes ?? 4 * 1024 * 1024);
  const send = options.fetch ?? globalThis.fetch;
  return createExporter(encoding, async (kind, encoded, abort) => {
    const deadline = Date.now() + timeout;
    const cancelled =
      abort && options.signal
        ? AbortSignal.any([abort, options.signal])
        : (abort ?? options.signal);
    cancelled?.throwIfAborted();
    const timer = AbortSignal.timeout(timeout);
    const signal = cancelled ? AbortSignal.any([cancelled, timer]) : timer;
    const body = Uint8Array.from(options.gzip ? await compress(encoded) : encoded);
    for (let attempt = 1; ; attempt++) {
      try {
        signal.throwIfAborted();
        const response = await send(paths.get(kind)!, {
          method: 'POST',
          headers,
          body,
          signal,
          redirect: 'manual',
        });
        if (signal.aborted || response.status !== 200) {
          void response.body?.cancel(signal.reason).catch(() => {});
          signal.throwIfAborted();
          throw new DeliveryError(
            'OTLP request returned HTTP ' + response.status,
            [408, 429, 502, 503, 504].includes(response.status),
            retryDelay(response.headers.get('retry-after')),
          );
        }
        const data = await readLimited(response, limit, signal);
        try {
          const type = response.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase();
          if (type && type !== contentTypes[encoding]) throw new Error('Unexpected content type');
          return decodeResponse(kind, data, encoding);
        } catch (cause) {
          throw new DeliveryError('Invalid OTLP response', false, undefined, { cause });
        }
      } catch (cause) {
        cancelled?.throwIfAborted();
        const error =
          cause instanceof DeliveryError
            ? cause
            : new DeliveryError('OTLP transport failed', true, undefined, { cause });
        const wait =
          error.retryAfterMs ??
          Math.round(Math.min(5000, 200 * 2 ** (attempt - 1)) * (0.8 + Math.random() * 0.4));
        if (
          !error.retryable ||
          attempt >= attempts ||
          Date.now() + wait >= deadline ||
          signal.aborted
        )
          throw error;
        await delay(wait, undefined, { signal }).catch((cause) => {
          cancelled?.throwIfAborted();
          throw new DeliveryError('OTLP transport timed out', true, undefined, { cause });
        });
      }
    }
  });
}

/** Match DeliveryError and optionally narrow its retryable. */
export function isDeliveryError<Value extends DeliveryError['retryable']>(
  error: unknown,
  retryable: Value,
  ...others: Value[]
): error is DeliveryError & { readonly retryable: Value };
export function isDeliveryError(
  error: unknown,
  ...values: DeliveryError['retryable'][]
): error is DeliveryError;
export function isDeliveryError(
  error: unknown,
  ...values: DeliveryError['retryable'][]
): error is DeliveryError {
  return (
    error instanceof DeliveryError && (values.length === 0 || values.includes(error.retryable))
  );
}
