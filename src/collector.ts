import { createServer as createSecureServer } from 'node:https';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { isIPv6 } from 'node:net';
import { promisify } from 'node:util';
import { gunzip } from 'node:zlib';
import { create, toBinary } from '@bufbuild/protobuf';
import { BinaryWriter } from '@bufbuild/protobuf/wire';
import { AnySchema, DurationSchema, durationFromMs } from '@bufbuild/protobuf/wkt';
import { Metadata, Server, ServerCredentials, status, type handleUnaryCall } from '@grpc/grpc-js';
import {
  contentTypes,
  decodeBatch,
  encodeError,
  encodeResponse,
  services,
  signals,
  type Encoding,
  type Signal,
} from './protocol.js';
import {
  createPipeline,
  InvalidRejectionCount,
  PayloadTooLarge,
  integer,
  newStats,
  type CollectorStats,
  type ProcessingOptions,
  type Sink,
} from './pipeline.js';
import { DeliveryError, memorySink } from './sinks.js';

import type { openQueue, QueueOptions, QueueStats } from './queue.js';

export type { QueueOptions, QueueStats } from './queue.js';
export {
  DeliveryError,
  fileSink,
  httpSink,
  jsonLine,
  memorySink,
  type HttpExporterOptions,
} from './sinks.js';
export {
  countItems,
  type CollectorStats,
  type ProcessingOptions,
  type Processor,
  type Sink,
} from './pipeline.js';

export interface CollectorOptions extends ProcessingOptions {
  host?: string;
  /** Use 0 for a free port. Default 4318. */
  port?: number;
  /** Set to 4317 or 0 to also serve OTLP/gRPC. */
  grpcPort?: number;
  maxRequestBytes?: number;
  maxConcurrentRequests?: number;
  shutdownTimeoutMs?: number;
  bearerToken?: string;
  /** PEM buffers shared by both listeners. Setting clientCa requires a trusted client certificate. */
  tls?: { cert: Buffer; key: Buffer; clientCa?: Buffer };
  /** Consecutive failed deliveries before /readyz returns 503. Default 3. */
  readinessFailureThreshold?: number;
  sink?: Sink;
  /** Acknowledge processed batches after committing them to local storage. Requires a sink. */
  queue?: QueueOptions;
  onError?: (cause: unknown) => void;
}

const decompress = promisify(gunzip);
class Failure extends Error {
  constructor(
    readonly http: number,
    readonly code: status,
    message: string,
    readonly retryAfterMs?: number,
  ) {
    super(message);
  }
}
const tooLarge = () =>
  new Failure(413, status.RESOURCE_EXHAUSTED, 'OTLP payload exceeds the request size limit');
async function readBody(req: IncomingMessage, limit: number): Promise<Buffer> {
  const compression = req.headers['content-encoding']?.toLowerCase() ?? 'identity';
  if (!['gzip', 'identity'].includes(compression))
    throw new Failure(415, status.UNIMPLEMENTED, 'Use identity or gzip compression');
  if (Number(req.headers['content-length']) > limit) throw tooLarge();
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    length += chunk.length;
    if (length > limit) throw tooLarge();
    chunks.push(chunk);
  }
  const body = Buffer.concat(chunks, length);
  if (compression === 'identity') return body;
  try {
    return await decompress(body, { maxOutputLength: limit });
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ERR_BUFFER_TOO_LARGE') throw tooLarge();
    throw new Failure(400, status.INVALID_ARGUMENT, 'Invalid gzip payload');
  }
}

function exposition(stats: CollectorStats, active: number, queue?: QueueStats) {
  const lines = ['# TYPE otelcol_in_flight gauge', 'otelcol_in_flight ' + active];
  for (const field of ['requests', 'accepted', 'rejected', 'filtered', 'failures'] as const) {
    const name = 'otelcol_' + field + '_total';
    lines.push('# TYPE ' + name + ' counter');
    for (const signal of signals)
      lines.push(name + '{signal="' + signal + '"} ' + stats[signal][field]);
  }
  if (queue) {
    const gauges = {
      size: queue.size,
      capacity: queue.capacity,
      bytes: queue.bytes,
      capacity_bytes: queue.maxBytes,
      failed: queue.failed,
    };
    const counters = {
      retries: queue.retries,
      delivered: queue.delivered,
      rejected: queue.rejected,
      enqueue_failures: queue.enqueueFailures,
    };
    for (const [field, value] of Object.entries(gauges)) {
      const name = 'otelcol_exporter_queue_' + field;
      lines.push('# TYPE ' + name + ' gauge', name + ' ' + value);
    }
    for (const [field, value] of Object.entries(counters)) {
      const name = 'otelcol_exporter_queue_' + field + '_total';
      lines.push('# TYPE ' + name + ' counter', name + ' ' + value);
    }
  }
  return lines.join('\n') + '\n';
}

function failure(error: unknown) {
  if (error instanceof Failure) return error;
  if (error instanceof PayloadTooLarge)
    return new Failure(413, status.RESOURCE_EXHAUSTED, error.message);
  if (
    error instanceof InvalidRejectionCount ||
    (error instanceof DeliveryError && !error.retryable)
  )
    return new Failure(500, status.INTERNAL, 'Permanent export failure');
  return new Failure(
    503,
    status.UNAVAILABLE,
    'Telemetry export unavailable',
    error instanceof DeliveryError ? error.retryAfterMs : undefined,
  );
}

function retryMetadata(problem: Failure) {
  if (problem.retryAfterMs === undefined) return;
  // google.rpc.Status.details (field 3) carries RetryInfo.retry_delay (field 1).
  const duration = durationFromMs(Math.min(problem.retryAfterMs, 315_576_000_000_000));
  const detail = create(AnySchema, {
    typeUrl: 'type.googleapis.com/google.rpc.RetryInfo',
    value: new BinaryWriter().uint32(10).bytes(toBinary(DurationSchema, duration)).finish(),
  });
  const bytes = new BinaryWriter()
    .raw(encodeError(problem.code, problem.message, 'protobuf'))
    .uint32(26)
    .bytes(toBinary(AnySchema, detail))
    .finish();
  const metadata = new Metadata();
  metadata.set('grpc-status-details-bin', Buffer.from(bytes));
  return metadata;
}

export async function startCollector(options: CollectorOptions = {}) {
  const host = options.host ?? '127.0.0.1';
  const address = isIPv6(host) ? '[' + host + ']' : host;
  const port = integer('port', options.port ?? 4318, 0, 65535);
  const grpcPort =
    options.grpcPort === undefined ? undefined : integer('grpcPort', options.grpcPort, 0, 65535);
  const limit = integer('maxRequestBytes', options.maxRequestBytes ?? 4 * 1024 * 1024);
  const concurrency = integer('maxConcurrentRequests', options.maxConcurrentRequests ?? 32);
  const shutdownMs = integer('shutdownTimeoutMs', options.shutdownTimeoutMs ?? 10000);
  const token = options.bearerToken;
  if (token !== undefined && !token.trim()) throw new Error('Expected a nonempty bearer token');
  const memory = memorySink();
  if (options.queue && !options.sink)
    throw new Error('A persistent queue requires a destination sink');
  let queue: ReturnType<typeof openQueue> | undefined;
  const threshold = integer('readinessFailureThreshold', options.readinessFailureThreshold ?? 3);
  const deliver = options.sink ?? memory.write;
  let consecutiveFailures = 0;
  let lastSuccessfulExport: string | null = null;
  const sink: Sink = async (batch) => {
    try {
      const result = await deliver(batch);
      if (result?.rejected) {
        consecutiveFailures++;
      } else {
        consecutiveFailures = 0;
        lastSuccessfulExport = new Date().toISOString();
      }
      return result;
    } catch (error) {
      consecutiveFailures++;
      throw error;
    }
  };
  const pipeline = createPipeline(options, (batch) => (queue ? queue.write(batch) : sink(batch)));
  const stats: CollectorStats = { traces: newStats(), metrics: newStats(), logs: newStats() };
  let active = 0;
  let drained: (() => void) | undefined;
  let closing: Promise<void> | undefined;
  function authorize(header: unknown) {
    if (token && header !== 'Bearer ' + token)
      throw new Failure(401, status.UNAUTHENTICATED, 'Bearer authentication required');
  }

  async function receive(signal: Signal, encoding: Encoding, read: () => Promise<Buffer>) {
    const counters = stats[signal];
    counters.requests++;
    if (closing || active >= concurrency) {
      counters.failures++;
      throw new Failure(503, status.UNAVAILABLE, 'Collector is busy');
    }
    active++;
    try {
      const bytes = await read();
      if (bytes.length > limit) throw tooLarge();
      let batch;
      try {
        batch = decodeBatch(signal, bytes, encoding);
      } catch {
        throw new Failure(400, status.INVALID_ARGUMENT, 'Invalid OTLP ' + signal + ' request');
      }
      const result = await pipeline(batch);
      counters.accepted += result.accepted;
      counters.filtered += result.filtered;
      counters.rejected += result.rejected;
      return encodeResponse(signal, encoding, {
        rejected: result.rejected,
        message: result.message.slice(0, 4096),
      });
    } catch (error) {
      counters.failures++;
      if (!(error instanceof Failure)) {
        try {
          options.onError?.(error);
        } catch {
          /* Keep the original failure. */
        }
      }
      throw error;
    } finally {
      if (--active === 0) drained?.();
    }
  }

  async function handle(req: IncomingMessage, res: ServerResponse) {
    const type = req.headers['content-type']?.split(';')[0]?.trim().toLowerCase();
    const encoding = type === contentTypes.protobuf ? 'protobuf' : 'json';
    const path = req.url?.split('?')[0];
    try {
      if (path === '/healthz' && req.method === 'GET') {
        res
          .writeHead(closing ? 503 : 200, { 'content-type': 'application/json' })
          .end(JSON.stringify({ status: closing ? 'draining' : 'ok' }));
        return;
      }
      if (path === '/readyz' && req.method === 'GET') {
        const q = queue?.stats();
        const utilization = q ? Math.max(q.size / q.capacity, q.bytes / q.maxBytes) : 0;
        const ready = !closing && consecutiveFailures < threshold && utilization < 1;
        res.writeHead(ready ? 200 : 503, { 'content-type': 'application/json' }).end(
          JSON.stringify({ ready, consecutiveFailures, lastSuccessfulExport, queueUtilization: utilization }),
        );
        return;
      }
      authorize(req.headers.authorization);
      if (path === '/metrics' && req.method === 'GET') {
        res
          .writeHead(200, { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' })
          .end(exposition(stats, active, queue?.stats()));
        return;
      }
      const signal = signals.find((name) => path === '/v1/' + name);
      if (!signal) throw new Failure(404, status.NOT_FOUND, 'Unknown OTLP endpoint');
      if (req.method !== 'POST') {
        res.setHeader('allow', 'POST');
        throw new Failure(405, status.UNIMPLEMENTED, 'Use POST');
      }
      if (type !== contentTypes[encoding])
        throw new Failure(
          415,
          status.UNIMPLEMENTED,
          'Use application/json or application/x-protobuf',
        );
      const response = await receive(signal, encoding, () => readBody(req, limit));
      if (closing) res.setHeader('connection', 'close');
      res.writeHead(200, { 'content-type': type }).end(response);
    } catch (error) {
      const problem = failure(error);
      if (!req.complete) {
        res.setHeader('connection', 'close');
        req.resume();
      }
      if (problem.http === 503) {
        const delay = Math.min(problem.retryAfterMs ?? 1000, Number.MAX_SAFE_INTEGER);
        res.setHeader('retry-after', Math.ceil(delay / 1000));
      }
      if (problem.http === 401) res.setHeader('www-authenticate', 'Bearer');
      res
        .writeHead(problem.http, { 'content-type': contentTypes[encoding] })
        .end(encodeError(problem.code, problem.message, encoding));
    }
  }
  const tls = options.tls;
  const listener = (req: IncomingMessage, res: ServerResponse) => {
    void handle(req, res);
  };
  const timeouts = { requestTimeout: 30000, headersTimeout: 10000 };
  const server = tls
    ? createSecureServer(
        {
          ...timeouts,
          cert: tls.cert,
          key: tls.key,
          ca: tls.clientCa,
          requestCert: !!tls.clientCa,
          rejectUnauthorized: true,
        },
        listener,
      )
    : createServer(timeouts, listener);
  const grpc =
    grpcPort === undefined ? undefined : new Server({ 'grpc.max_receive_message_length': limit });
  const identity = (bytes: Buffer) => bytes;
  let grpcAddress: string | undefined;
  try {
    if (options.queue) {
      const { openQueue } = await import('./queue.js');
      queue = openQueue(options.queue, sink, options.onError);
    }
    if (grpc && grpcPort !== undefined) {
      for (const signal of signals) {
        const exportCall: handleUnaryCall<Buffer, Buffer> = (call, done) => {
          const run = async () => {
            authorize(call.metadata.get('authorization')[0]);
            return receive(signal, 'protobuf', async () => call.request);
          };
          void run().then(
            (data) => done(null, data),
            (error) => {
              const problem = failure(error);
              done({ code: problem.code, details: problem.message }, null, retryMetadata(problem));
            },
          );
        };
        grpc.addService(
          {
            Export: {
              path: '/' + services[signal].typeName + '/Export',
              requestStream: false,
              responseStream: false,
              requestSerialize: identity,
              requestDeserialize: identity,
              responseSerialize: identity,
              responseDeserialize: identity,
            },
          },
          { Export: exportCall },
        );
      }
      const credentials = tls
        ? ServerCredentials.createSsl(
            tls.clientCa ?? null,
            [{ cert_chain: tls.cert, private_key: tls.key }],
            !!tls.clientCa,
          )
        : ServerCredentials.createInsecure();
      const bound = await new Promise<number>((resolve, reject) =>
        grpc.bindAsync(address + ':' + grpcPort, credentials, (err, value) =>
          err ? reject(err) : resolve(value),
        ),
      );
      grpcAddress = address + ':' + bound;
    }
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(port, host, () => {
        server.off('error', reject);
        resolve();
      });
    });
    queue?.start();
  } catch (error) {
    if (server.listening) server.close();
    grpc?.forceShutdown();
    queue?.close();
    throw error;
  }
  const bound = server.address();
  if (!bound || typeof bound === 'string') throw new Error('Expected a TCP address');
  function close() {
    return (closing ??= (async () => {
      // The peer can disconnect before an asynchronous sink acknowledges its batch.
      const finished = new Promise<void>((resolve) => {
        drained = resolve;
        if (!active) resolve();
      });
      let expire!: () => void;
      const timeout = new Promise<void>((resolve) => {
        expire = resolve;
      });
      const timer = setTimeout(() => {
        expire();
        drained?.();
        server.closeAllConnections();
        grpc?.forceShutdown();
      }, shutdownMs);
      try {
        await Promise.all([
          finished,
          queue && Promise.race([queue.stop(), timeout]),
          new Promise<void>((resolve) => server.close(() => resolve())),
          grpc && new Promise<void>((resolve) => grpc.tryShutdown(() => resolve())),
        ]);
      } finally {
        clearTimeout(timer);
        queue?.close();
      }
    })());
  }
  return {
    url: (tls ? 'https://' : 'http://') + address + ':' + bound.port,
    grpcAddress,
    port: bound.port,
    stats: () => structuredClone(stats),
    queue: queue ? { stats: queue.stats, retryFailed: queue.retryFailed } : undefined,
    batches: memory.batches,
    close,
    [Symbol.asyncDispose]: close,
  };
}
export { grpcSink, type GrpcExporterOptions } from './grpc.js';
