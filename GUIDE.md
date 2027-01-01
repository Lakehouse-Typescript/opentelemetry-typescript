# OpenTelemetry instrumentation and forwarding

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Trace Node.js HTTP and fetch](#trace-nodejs-http-and-fetch) · [Capture and replay](#capture-and-replay) · [Forward to an upstream endpoint](#forward-to-an-upstream-endpoint)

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

If a collector rejects large metric exports with HTTP 413, try `maxMetricBatchSize: 512` in `createTelemetry`. A collection of 1,200 points then goes out in three requests of 512, 512 and 176 points. Each histogram counts as one point per attribute set, including its buckets and trace links. Check the encoded request size against your receiver's byte limit, especially for large labels or many buckets.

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

## Build OTLP batches from native values

Use `createBatch` to send an existing span, log record or metric point with its original timestamp and IDs. Supply nanoseconds as `bigint` and identifiers as byte arrays. `createAttributes` maps `bigint` to signed int64, `number` to double, and strings, booleans and byte arrays to their OTLP counterparts.

```ts
import { createAttributes, createBatch, httpSink } from 'opentelemetry-typescript';

const record = {
  timeUnixNano: 1798550000000000001n,
  traceId: Buffer.from('0123456789abcdef0123456789abcdef', 'hex'),
  spanId: Buffer.from('0123456789abcdef', 'hex'),
  attributes: createAttributes({ request_id: 9007199254740993n, region: 'Zürich' }),
};
const batch = createBatch('logs', {
  resourceLogs: [{ scopeLogs: [{ logRecords: [record] }] }],
});
const send = httpSink({ endpoint: 'http://127.0.0.1:4318', gzip: true });
await send(batch);
```

Use `resourceSpans`, `resourceLogs` and `resourceMetrics` for their respective signals. `BatchInit<'traces'>` provides the input type for span builders. The builder accepts generated messages and reuses byte buffers. Keep their contents stable through encoding. Use the generated oneof fields for structured values such as arrays and nested log bodies.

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

## Send retrieval traces to MLflow

Set `signals: ['traces']` when a tracking server collects traces. The SDK posts each batch to `/v1/traces` under the endpoint. The experiment header selects the destination in MLflow.

```ts
import { createTelemetry } from 'opentelemetry-typescript';

const sdk = createTelemetry({
  serviceName: 'receipt-search',
  endpoint: 'http://127.0.0.1:5000',
  headers: { 'x-mlflow-experiment-id': '7' },
  protocol: 'http/json',
  signals: ['traces'],
});

try {
  const traceId = await sdk.withSpan('retrieve', async (parent) => {
    parent.setAttribute('snapshot.id', '9223372036854775807');
    await sdk.withSpan('search', (span) => {
      span.setAttribute('openinference.span.kind', 'RETRIEVER');
      span.setAttribute('receipt.id', '9007199254740993');
    });
    return parent.spanContext().traceId;
  });
  await sdk.forceFlush();
  console.log('MLflow trace', 'tr-' + traceId);
} finally {
  await sdk.shutdown();
}
```

Pass wide identifiers as decimal strings to keep every digit. The HTTP JSON trace exporter uses the SDK’s JSON serializer directly and keeps integer attributes in OTLP decimal string form. The default protocol is HTTP protobuf.

Choose any combination of `traces`, `metrics` and `logs`. By default, the SDK enables all three. Environment settings such as `OTEL_METRICS_EXPORTER=none` still apply. With `registerGlobals: true`, the SDK registers only the selected providers and includes context propagation with traces.
