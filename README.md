# OpenTelemetry TypeScript — Node.js SDK and collector

Collect OpenTelemetry traces, metrics, and logs from Node.js services with a TypeScript SDK and collector. Send data over OTLP/HTTP or OTLP/gRPC, inspect spans locally, or forward telemetry to an observability backend.

[Quick start](#quick-start) · [Trace HTTP](#trace-nodejs-http-and-fetch) · [Capture and replay](#capture-and-replay) · [Features](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/FEATURES.md) · [Collector](#start-a-collector) · [Development](#development)

Node.js 22.15+ · ES modules · [Apache 2.0](LICENSE)

## Quick start

The installed command is `opentelemetry`. Its aliases are `opentelemetry-ts` and `opentelemetry-typescript`.

Run the bundled checkout example for a self-contained trace. To send data
from a separate process, [start a collector](#start-a-collector) and point the SDK at its URL.

```sh
npm install opentelemetry-typescript
node node_modules/opentelemetry-typescript/examples/checkout.mjs
```

The [checkout example](examples/checkout.mjs) starts a temporary collector on a free loopback port, records an order, prints the received data and closes both sides. Expect two spans, one metric point and one log. The child span and the log share a span ID. The collector replaces the customer email with `[REDACTED]`.

## Start a collector

```sh
npx opentelemetry serve --redact authorization --redact customer.email
```

The CLI listens on `127.0.0.1:4318` for HTTP and `127.0.0.1:4317` for gRPC. It writes one JSON line per batch to stdout and diagnostics to stderr. In a second terminal, send a sample and check the counters.

```sh
npx opentelemetry demo --endpoint http://127.0.0.1:4318
curl --fail http://127.0.0.1:4318/healthz
curl --fail http://127.0.0.1:4318/metrics
```

A ready collector returns `{"status":"ok"}`. Look for
`otelcol_accepted_total` with the labels `traces`, `metrics` and `logs`.
Run the demo again to see each counter increase.

Use `Ctrl+C` to drain requests and close the listeners. Run `opentelemetry --help` for all options.

## Trace Node.js HTTP and fetch

Start your application with the preload to instrument Node.js HTTP, HTTPS and fetch, register the global providers, and flush on natural process exit.

```sh
OTEL_SERVICE_NAME=orders OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  node --import opentelemetry-typescript/register app.mjs
```

For services with their own shutdown handlers, import `telemetry` from `opentelemetry-typescript/register` and await `telemetry.shutdown()` after draining application requests.

### Record operations explicitly

```ts
import { createTelemetry, SeverityNumber } from 'opentelemetry-typescript';

const sdk = createTelemetry({
  serviceName: 'orders',
  endpoint: 'http://127.0.0.1:4318',
});
const orders = sdk.meter.createCounter('orders.completed');

try {
  await sdk.withSpan('checkout', async (span) => {
    span.setAttribute('order.items', 2);
    orders.add(1, { region: 'west' });
    sdk.logger.emit({ severityNumber: SeverityNumber.INFO, body: 'Order completed' });
  });
} finally {
  await sdk.shutdown();
}
```

Create one SDK per service and reuse its instruments across requests. `withSpan` keeps the span active across awaits, records thrown errors and ends the span. `forceFlush()` exports pending batches and collects metrics. `shutdown()` performs a final collection and releases resources. Each call returns a promise.

When forwarding batches with `httpSink` from `opentelemetry-typescript/collector`, pass
`httpSink({ endpoint, signal: controller.signal })` to share an `AbortController`
across deliveries. Calling `controller.abort()` interrupts active response reads
and retry waits. Use `timeoutMs` to set a separate deadline for each delivery.

### Propagate context across services

Add this handler alongside the `sdk` declaration above. It keeps the
server span open while the inventory response body is read. Pass the
inventory service URL from your application configuration.

```ts
import { extract, inject, SpanKind } from 'opentelemetry-typescript';

async function fulfill(request: Request, inventoryUrl: URL) {
  const parent = extract(request.headers);
  return sdk.withSpan('fulfill', async () => {
    const response = await fetch(inventoryUrl, { headers: inject() });
    if (!response.ok) throw new Error(`Inventory returned ${response.status}`);
    return response.json();
  }, { kind: SpanKind.SERVER }, parent);
}
```

`extract` accepts a Headers object or a Node.js header record. `inject` writes W3C Trace Context and Baggage into a header record. Forward baggage to trusted destinations.

## Capture and replay

```sh
npx opentelemetry serve --file orders.ndjson --min-severity 9 --resource region=west
```

Send data, stop the collector, then replay the capture to a running receiver.

```sh
npx opentelemetry replay orders.ndjson --endpoint http://127.0.0.1:4317 --protocol grpc
```

Each line contains `signal` and `data`. The data uses OTLP JSON. Replays preserve the original IDs and timestamps. Each run sends the file from the beginning. Replay preserves quoted and unquoted 64-bit integers and reports the line number of a malformed capture.

## Forward to an upstream endpoint

```sh
npx opentelemetry serve --forward https://collector.example.org --gzip --redact cookie
```

Use a separate upstream address. HTTP base URLs receive `/v1/traces`, `/v1/metrics` and `/v1/logs` suffixes. For gRPC, use `--protocol grpc` with a host and port such as `https://collector.example.org:4317`. See the [programmatic forwarding example](examples/forward.mjs).

For protected listeners, supply `--cert server.pem --key server-key.pem`. Add `--client-ca ca.pem` to require trusted client certificates. Set `OTEL_COLLECTOR_TOKEN` to require a bearer token for ingestion and collector metrics. Clients can set `OTEL_EXPORTER_OTLP_HEADERS` to `authorization=Bearer%20TOKEN`. Use TLS for traffic beyond loopback. Restrict access to captures and stdout because they contain telemetry payloads.

### Keep forwarding through an outage

Add a queue file to acknowledge incoming batches after a local disk commit. The collector resumes delivery automatically when the upstream recovers or the process restarts.

```sh
npx opentelemetry serve --forward https://collector.example.org \
  --queue orders.sqlite --queue-capacity 1000 --queue-max-bytes 268435456 \
  --redact authorization --redact customer.email
```

Use a private directory on persistent local storage. Restart with the same queue path and upstream URL. Watch `otelcol_exporter_queue_size` and `otelcol_exporter_queue_failed` on `/metrics`. For a permanent failure, correct the cause and append `--retry-failed` to the startup command once. The [delivery guide](FEATURES.md#durable-forwarding) explains acknowledgement, capacity, retries and duplicate delivery.

## Handle errors

Import `isDeliveryError` from `opentelemetry-typescript` or
`opentelemetry-typescript/errors`. `isDeliveryError(error, true)` narrows
`error.retryable` to `true`. Use `error.retryAfterMs` to plan the next
attempt.

## Development

| Command | Purpose |
| --- | --- |
| `npm test` | Compile and run protocol, transport, SDK, instrumentation and CLI tests |
| `npm run typecheck` | Run strict TypeScript checks |
| `npm run format:check` | Check authored sources, scripts, tests and examples |
| `npm run generate` | Regenerate TypeScript bindings from the local OTLP snapshot |
| `npm run test:package` | Install the tarball in a temporary consumer and verify types, CLI and example |
| `npm run test:go` | Round-trip the upstream fixtures through Go Collector pdata with Go 1.26+ |

OpenSSL enables the ephemeral mutual TLS test. The package test uses npm to install dependencies in its temporary directory. The Go check uses the local module cache or downloads the listed Go modules.

### Recover queued telemetry

The queue commits a batch before acknowledging it. The recovery tests stop
the process between acknowledgement and delivery, then check replay order,
redaction and byte limits after restart.

```sh
npm run build
node --test test/queue.test.mjs
```
