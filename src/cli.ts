#!/usr/bin/env node
import { createRequire } from 'node:module';
import { parseArgs } from 'node:util';
import { createReadStream, readFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { startCollector, fileSink, jsonLine, type Sink } from './collector.js';
import { configuredSink, pairs } from './config.js';
import { decodeJsonLine, type Batch } from './protocol.js';
import { createTelemetry, SeverityNumber } from './sdk.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName =
  invokedName === 'opentelemetry-ts' || invokedName === 'opentelemetry-typescript'
    ? invokedName
    : 'opentelemetry';

const help = `Usage: ${cliName} [serve | demo | replay FILE] [options]

  serve                 Collect OTLP and write one JSON line per batch to stdout
  demo                  Send a trace, log and metric to an OTLP endpoint
  replay FILE           Send captured JSON lines to an OTLP endpoint

Collector options
  --host HOST           Bind address (127.0.0.1)
  --port PORT           OTLP/HTTP port (4318)
  --grpc-port PORT      OTLP/gRPC port (4317)
  --no-grpc             Serve HTTP only
  --cert PATH           PEM certificate chain for both listeners
  --key PATH            PEM private key for both listeners
  --client-ca PATH      Require client certificates issued by this CA
  --file PATH           Append JSON lines to a private file
  --forward URL         Forward to an OTLP endpoint
  --queue PATH          Persist processed batches for --forward in SQLite
  --queue-capacity N    Maximum retained batches (1000)
  --queue-max-bytes N   Maximum stored payload bytes (268435456)
  --retry-failed        Replay permanently failed batches at startup
  --redact KEY          Replace matching values, repeat for multiple keys
  --resource KEY=VALUE  Set a resource attribute, repeat for multiple keys
  --min-severity N      Filter logs by numeric severity (0–24)
  --max-bytes N         Maximum request bytes (4194304)
  --concurrency N       Maximum simultaneous exports (32)

Export options
  --endpoint URL        Destination for demo or replay
  --protocol NAME       http/protobuf, http/json or grpc
  --gzip                Compress outgoing payloads
  -h, --help            Show this help
  --version             Print the installed version

Example:
  ${cliName} serve --file telemetry.jsonl --no-grpc

OTEL_COLLECTOR_TOKEN protects ingestion and /metrics. OTEL_EXPORTER_OTLP_*
configures outbound delivery. Diagnostics go to stderr.`;

const string = { type: 'string' } as const;
const flag = { type: 'boolean' } as const;
async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const { positionals, values: v } = parseArgs({
    allowPositionals: true,
    options: {
      cert: string,
      key: string,
      'client-ca': string,
      host: string,
      port: string,
      'grpc-port': string,
      'no-grpc': flag,
      file: string,
      forward: string,
      queue: string,
      'queue-capacity': string,
      'queue-max-bytes': string,
      'retry-failed': flag,
      redact: { ...string, multiple: true },
      resource: { ...string, multiple: true },
      'min-severity': string,
      'max-bytes': string,
      concurrency: string,
      endpoint: string,
      protocol: string,
      gzip: flag,
      help: { ...flag, short: 'h' },
    },
  });
  if (v.help) {
    console.log(help);
    return;
  }
  const [command = 'serve', file] = positionals;
  if (
    !['serve', 'demo', 'replay'].includes(command) ||
    (command === 'replay' ? positionals.length !== 2 : positionals.length > 1)
  )
    throw new Error('Expected serve, demo or replay FILE. Run --help for usage.');
  if (command === 'serve' && v.endpoint !== undefined)
    throw new Error('Use --forward URL to forward collected data');
  if (
    command !== 'serve' &&
    Object.keys(v).some((key) => !['endpoint', 'protocol', 'gzip'].includes(key))
  )
    throw new Error('Collector options apply to serve');
  if (v.file !== undefined && v.forward !== undefined)
    throw new Error('Choose either --file or --forward');
  if (v['no-grpc'] && v['grpc-port'] !== undefined)
    throw new Error('Choose either --no-grpc or --grpc-port');
  if (v.queue !== undefined && (!v.queue.trim() || !v.forward))
    throw new Error('Use --queue PATH with --forward URL');
  if (
    !v.queue &&
    (v['queue-capacity'] !== undefined || v['queue-max-bytes'] !== undefined || v['retry-failed'])
  )
    throw new Error('Queue options require --queue PATH');
  const env = { ...process.env };
  const protocol = v.protocol;
  if (
    protocol !== undefined &&
    protocol !== 'http/protobuf' &&
    protocol !== 'http/json' &&
    protocol !== 'grpc'
  )
    throw new Error('Expected http/protobuf, http/json or grpc');
  if (v.file !== undefined && !v.file.trim()) throw new Error('Expected an output file path');
  if (command === 'serve' && !v.forward && (protocol || v.gzip))
    throw new Error('Use --forward URL with --protocol or --gzip');
  const endpoint = v.forward ?? v.endpoint;
  if (endpoint !== undefined && !endpoint.trim()) throw new Error('Expected an endpoint URL');
  const config: import('./config.js').ExportOptions = {
    ...(protocol ? { protocol } : {}),
    ...(endpoint ? { endpoint } : {}),
    ...(v.gzip ? { gzip: true } : {}),
  };
  if (command === 'demo') {
    const sdk = createTelemetry({
      ...config,
      env,
      serviceName: env.OTEL_SERVICE_NAME || 'otel-demo',
    });
    try {
      await sdk.withSpan('checkout', async (span) => {
        span.setAttribute('order.items', 2);
        sdk.meter.createCounter('orders.completed').add(1, { region: 'eu' });
        sdk.logger.emit({ severityNumber: SeverityNumber.INFO, body: 'Order completed' });
      });
    } finally {
      await sdk.shutdown();
    }
    return;
  }
  if (command === 'replay' && file) {
    const exporter = configuredSink(config, env);
    let line = 0;
    try {
      for await (const text of createInterface({
        input: createReadStream(file),
        crlfDelay: Infinity,
      })) {
        line++;
        if (!text.trim()) continue;
        let batch: Batch;
        try {
          batch = decodeJsonLine(text);
        } catch {
          throw new Error('Invalid captured batch on line ' + line);
        }
        const result = await exporter.write(batch);
        if (result?.rejected)
          throw new Error('Rejected ' + result.rejected + ' items on line ' + line);
      }
    } finally {
      exporter.close();
    }
    return;
  }
  if (!!v.cert !== !!v.key || (v['client-ca'] && !v.cert))
    throw new Error('Use --cert and --key together for TLS');
  const tls =
    v.cert && v.key
      ? {
          cert: readFileSync(v.cert),
          key: readFileSync(v.key),
          ...(v['client-ca'] ? { clientCa: readFileSync(v['client-ca']) } : {}),
        }
      : undefined;
  const stdout: Sink = (batch) =>
    new Promise<void>((resolve, reject) =>
      process.stdout.write(jsonLine(batch), (error) => (error ? reject(error) : resolve())),
    );
  const host = v.host ?? '127.0.0.1';
  const port = Number(v.port ?? 4318);
  const grpcPort = v['no-grpc'] ? undefined : Number(v['grpc-port'] ?? 4317);
  if (v.forward) {
    const target = new URL(v.forward.includes('://') ? v.forward : 'https://' + v.forward);
    const upstreamPort = Number(target.port || (target.protocol === 'https:' ? 443 : 80));
    const upstreamHost = target.hostname.replace(/^\[|\]$/g, '');
    const local = ['127.0.0.1', '::1', 'localhost'];
    const sameHost =
      upstreamHost === host ||
      (local.includes(upstreamHost) &&
        (['0.0.0.0', '::'].includes(host) ||
          (local.includes(host) && [host, upstreamHost].includes('localhost'))));
    if (sameHost && (upstreamPort === port || upstreamPort === grpcPort))
      throw new Error('Choose an upstream address distinct from the collector listeners');
  }
  const forward = v.forward ? configuredSink(config, env) : undefined;
  try {
    const collector = await startCollector({
      ...(tls ? { tls } : {}),
      host,
      port,
      ...(grpcPort === undefined ? {} : { grpcPort }),
      ...(env.OTEL_COLLECTOR_TOKEN !== undefined ? { bearerToken: env.OTEL_COLLECTOR_TOKEN } : {}),
      maxRequestBytes: Number(v['max-bytes'] ?? 4194304),
      maxConcurrentRequests: Number(v.concurrency ?? 32),
      redactKeys: v.redact ?? [],
      resourceAttributes: pairs(v.resource?.join(',')),
      minimumSeverity: Number(v['min-severity'] ?? 0),
      ...(v.queue && v.forward
        ? {
            queue: {
              path: v.queue,
              destination: v.forward,
              capacity: Number(v['queue-capacity'] ?? 1000),
              maxBytes: Number(v['queue-max-bytes'] ?? 268435456),
              retryFailed: v['retry-failed'] ?? false,
              onPartialSuccess: (signal, result) =>
                console.error('Partial delivery', signal, result.rejected, 'rejected'),
            },
          }
        : {}),
      sink: forward?.write ?? (v.file ? fileSink(v.file) : stdout),
      onError: (error) =>
        console.error('Export failed', error instanceof Error ? error.message : 'unknown error'),
    });
    console.error(
      'OTLP/HTTP ' +
        collector.url +
        (collector.grpcAddress ? '  OTLP/gRPC ' + collector.grpcAddress : ''),
    );
    await new Promise<void>((resolve) => {
      const stop = () => {
        process.off('SIGINT', stop);
        process.off('SIGTERM', stop);
        resolve();
      };
      process.once('SIGINT', stop);
      process.once('SIGTERM', stop);
    });
    await collector.close();
  } finally {
    forward?.close();
  }
}
main().catch((error) => {
  if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    const message = error.message.split('. To specify a positional argument')[0];
    console.error(`${cliName}: ${message}\nRun ${cliName} --help for usage.`);
  } else {
    console.error(error instanceof Error ? error.message : String(error));
  }
  process.exitCode = 1;
});
