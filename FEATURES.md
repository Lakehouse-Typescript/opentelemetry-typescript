# OpenTelemetry TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Entry points](#entry-points) · [SDK](#sdk) · [Collector](#collector) · [Durable forwarding](#durable-forwarding) · [Compatibility checks](#compatibility-checks)

The package combines the official [OpenTelemetry JavaScript SDKs](https://github.com/open-telemetry/opentelemetry-js) with a TypeScript collector, OTLP codecs, transports and service helpers. The wire reference is [OTLP 1.12.0](https://github.com/open-telemetry/opentelemetry-proto/tree/v1.12.0). The [OTLP specification](https://opentelemetry.io/docs/specs/otlp/) defines the request, response and retry behavior.

## Entry points

| Import | Use |
| --- | --- |
| `opentelemetry-typescript` | SDK, collector, signals, codecs and sinks |
| `opentelemetry-typescript/sdk` | Manual tracing, logging, metrics and W3C propagation |
| `opentelemetry-typescript/instrumentation` | `instrumentNode()` with HTTP, fetch and optional additional instrumentations |
| `opentelemetry-typescript/register` | Preload and shared `telemetry` instance |
| `opentelemetry-typescript/collector` | Programmatic server, processing and delivery |
| `opentelemetry-typescript/errors` | `DeliveryError` and `isDeliveryError` for retry decisions |
| `opentelemetry-typescript/protocol` | Generated schemas, typed batches, JSON and Protobuf conversions |

## SDK

`createTelemetry` returns a tracer, meter, logger, all three providers and lifecycle helpers. Named providers support additional instrumentation scopes. By default each SDK uses its own providers and shares the process context manager. Set `registerGlobals: true` for libraries that use the global API. Register one global owner at a time. The preload and `instrumentNode()` register globals automatically.

- Traces support asynchronous parentage, links, events, exceptions, status, attribute limits, custom samplers and parent-based ratio sampling.
- Metrics support counters, up/down counters, gauges, histograms, observable instruments, views, a series cardinality limit and periodic collection. Cumulative collection is the default. Delta mode produces changes for counters, observable counters and histograms. Low-memory mode uses deltas for synchronous counters and histograms.
- Logs support severity, structured bodies, events and automatic trace correlation.
- Trace and log processors batch up to 512 records, queue up to 2,048 and use a 1,000 ms delay by default. Size queues for peak volume. The SDK can drop new records at capacity.
- Set `processorMetrics: true` in `createTelemetry` to include queue size, capacity and processed counts in metric exports. Filter `otel.sdk.processor.span.processed` and `otel.sdk.processor.log.processed` by `error.type=queue_full` to count drops. Export failures carry the error name. These instruments come from the upstream SDK's experimental processor metrics.
- Set `maxBatchSize` to limit spans, log records or metric data points per request. Set `maxMetricBatchSize` to override that limit for metrics alone. Both options take positive integers. Without either option, each metric collection is sent in one request.
- During flush and shutdown, each SDK sends at most 16 trace batches concurrently through its built-in HTTP or gRPC exporter. Set `maxConcurrentTraceExports` to a positive integer to match receiver capacity. Retries keep their slot. Time waiting for a slot counts toward `OTEL_BSP_EXPORT_TIMEOUT`. Custom sinks control their own concurrency.
- Pass `onError(signal, error)` and `onPartialSuccess(signal, result)` for delivery diagnostics. Flush and shutdown surface recorded export failures. The partial result contains a rejected count and message.

### Follow a histogram observation to its trace

Use `createExemplarHistogram` when a latency chart should lead to the request that produced a measurement. The SDK sends the histogram through the same OTLP endpoint as its other metrics. Point the SDK at your collector with `OTEL_EXPORTER_OTLP_ENDPOINT`.

```js
import { readFile } from 'node:fs/promises';
import { createTelemetry } from 'opentelemetry-typescript/sdk';

const sdk = createTelemetry({ serviceName: 'catalog' });
const latency = sdk.createExemplarHistogram('catalog.read.duration', {
  unit: 's',
  boundaries: [0.001, 0.005, 0.01, 0.05, 0.1, 1],
});

try {
  await sdk.withSpan('read manifest', async () => {
    const start = performance.now();
    await readFile('package.json');
    latency.record((performance.now() - start) / 1000, { operation: 'manifest' });
  });
} finally {
  await sdk.shutdown();
}
```

Use the same unit for measurements and bucket boundaries. Each finite, nonnegative observation contributes to the count, sum, minimum, maximum and bucket counts. Bounds are inclusive and strictly increasing. The final bucket collects larger values.

For each attribute set and bucket, the most recent measurement under a valid sampled span carries its value, observation time, trace ID and span ID. Pass an explicit OpenTelemetry context as the third argument to `record` to select a parent. Each export interval starts with fresh exemplars, including when counts are cumulative. Trace and span IDs stay on the exemplar so metric labels keep their usual cardinality.

Choose a distinct metric name and use string, boolean or finite numeric attributes. The SDK applies `metricCardinalityLimit` per instrument and reserves one series for `otel.metric.overflow=true`. This dedicated metric producer uses the supplied boundaries directly. Regular meter instruments continue to use the configured views.

### Send native histograms to Prometheus

Set the [OTLP histogram aggregation](https://opentelemetry.io/docs/specs/otel/metrics/sdk_exporters/otlp/) when a metric spans a wide range of values. The SDK selects base-2 exponential buckets for ordinary meter histograms. A matching view can select different buckets, and `createExemplarHistogram` keeps its supplied bounds.

```js
import { createTelemetry } from 'opentelemetry-typescript/sdk';

const sdk = createTelemetry({
  serviceName: 'shop',
  signals: ['metrics'],
  endpoint: 'http://127.0.0.1:9090/api/v1/otlp',
  metricHistogramAggregation: 'base2_exponential_bucket_histogram',
});
try {
  const duration = sdk.meter.createHistogram('order.duration', { unit: 's' });
  for (const seconds of [0.125, 0.5, 2]) duration.record(seconds, { route: '/orders' });
} finally {
  await sdk.shutdown();
}
```

Enable the Prometheus OTLP receiver and query `order_duration_seconds` for a Grafana heatmap or `histogram_count(order_duration_seconds)` for the observation count. The default temporality is cumulative. For delta exports, enable `otlp-deltatocumulative` on the receiver. The programmatic aggregation setting takes precedence over the environment.

### Export deadlines

Set a per-batch deadline with `OTEL_BSP_EXPORT_TIMEOUT` for traces, `OTEL_BLRP_EXPORT_TIMEOUT` for logs and `OTEL_METRIC_EXPORT_TIMEOUT` for metrics. Each defaults to 30 seconds. The metric interval also caps the metric deadline. These values use milliseconds.

The first deadline to expire wins. For example, with a 5,000 ms trace deadline, a batch that waits 2,000 ms for an export slot has 3,000 ms left for delivery, including retries. The SDK cancels the built-in HTTP request or gRPC call on expiry. For a custom sink, the SDK stops waiting and ignores late results. The sink controls cancellation of its own work.

### Environment

Explicit SDK export options take precedence over environment settings. Set `env: {}` to isolate a configuration. The SDK reads signal-specific export settings only for enabled signals. Values for header and resource lists use comma-separated `key=value` pairs with percent-encoded values.

| Variable family | Supported settings |
| --- | --- |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | Service identity and resource metadata |
| `OTEL_SDK_DISABLED` | `true` disables SDK exports |
| `OTEL_{TRACES,METRICS,LOGS}_EXPORTER` | `none` disables an individual signal, `otlp` is the default |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | `always_on`, `always_off`, `traceidratio` and their `parentbased_` variants, with a ratio from 0 to 1 |
| `OTEL_EXPORTER_OTLP_*` | `ENDPOINT`, `PROTOCOL`, `HEADERS`, `TIMEOUT`, `COMPRESSION` and `INSECURE` for scheme-free gRPC targets |
| `OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_*` | Signal-specific settings override shared settings. HTTP signal endpoints are complete URLs |
| `OTEL_BSP_*`, `OTEL_BLRP_*` | `MAX_QUEUE_SIZE`, `MAX_EXPORT_BATCH_SIZE`, `SCHEDULE_DELAY`, `EXPORT_TIMEOUT` |
| `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_METRIC_EXPORT_TIMEOUT` | Collection interval and timeout in milliseconds |
| `OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION` | `explicit_bucket_histogram` (default), `base2_exponential_bucket_histogram` |
| `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | `cumulative`, `delta`, `lowmemory` |

## Collector

```ts
import { startCollector, fileSink } from 'opentelemetry-typescript/collector';

const collector = await startCollector({
  port: 4318,
  grpcPort: 4317,
  minimumSeverity: 9,
  resourceAttributes: { region: 'west' },
  redactKeys: ['authorization', 'customer.email'],
  sink: fileSink('orders.ndjson'),
});
```

Use `port: 0` or `grpcPort: 0` for a free port. Programmatic startup enables gRPC when `grpcPort` is set. Read `url` and `grpcAddress` for the bound endpoints. Call `await collector.close()` to drain listeners. The default grace period is ten seconds.

| Route | Behavior |
| --- | --- |
| `POST /v1/traces` | Spans, events, links and status |
| `POST /v1/metrics` | Gauge, sum, histogram, exponential histogram and summary points |
| `POST /v1/logs` | Log records and events |
| `GET /healthz` | Public listener health, subject to transport-level authentication |
| `GET /metrics` | Prometheus text counters for collector requests, accepted, rejected, filtered and failed items plus the in-flight gauge |

HTTP accepts `application/json` and `application/x-protobuf` with identity or gzip encoding. The receiver replies in the request encoding. gRPC serves the three unary OTLP Export methods. The default request budget is 4 MiB and the processing limit is 32 concurrent requests. HTTP applies the size limit before and after decompression.

### Processing and delivery

1. The collector checks span IDs, names and timing. Metric points require a nonzero `timeUnixNano`. Sums and both histogram types use delta or cumulative temporality. Gauges use only the observation time. Validation also covers value presence, time ordering, bucket totals, bounds and summary quantiles. The collector keeps valid points and includes exemplars that pass validation. It retains optional log IDs that pass validation. The severity filter retains records with unspecified severity.
2. Configured resource attributes replace matching keys. Custom `processors` run in order and can mutate the typed batch. Key-based redaction runs last and covers nested structured values. Plain text and unlisted keys retain their contents.
3. The collector awaits the sink and returns partial success for rejected items. Counts use incoming spans, metric points or log records. When processors add records, the collector counts downstream rejections against the original input up to the number forwarded. Filtered records have their own counter. Use `collector.stats()` for a snapshot.
4. A sink receives a discriminated `Batch`. It can complete synchronously or asynchronously, return `{ rejected, message }` for partial success, or throw to signal a delivery failure. Use `batchJson(batch)` for JSON-safe data including hex IDs and decimal 64-bit integers.

The default embedded sink holds the latest 100 batches in memory. `memorySink(capacity)` lets tests choose the bound. `fileSink(path)` serializes appends and creates files with mode 0600. `httpSink(options)` returns a callable sink. `grpcSink(options)` exposes `write` and `close`. Close the gRPC client after draining the collector.

Pass an `AbortSignal` as `signal` to either transport to cancel active deliveries and retry waits together. Calling `grpcSink`’s `close()` also cancels pending calls and releases the channel. The CLI drains the collector before closing its outbound connections.

When an upstream asks a forwarding collector to wait, the collector passes the delay to its clients. HTTP uses `Retry-After` rounded up to whole seconds. gRPC uses `RetryInfo` with millisecond precision. Custom sinks can supply the delay by throwing `new DeliveryError('Busy', true, 1500)`.

HTTP and gRPC exporters use a ten-second deadline, three attempts, jittered backoff and a 4 MiB response budget by default. HTTP retries transport failures and status 408, 429, 502, 503 and 504, honoring Retry-After within the deadline. gRPC honors RetryInfo and retries resource exhaustion only with server recovery guidance. Partial success ends the attempt sequence. Transport retries can deliver duplicates after a lost response. Default forwarding waits for upstream acknowledgement. Use file capture and explicit replay for offline workflows.

## Durable forwarding

Use `queue` with an explicit `sink` to decouple receiver acknowledgement from upstream availability. The collector loads Node's built-in SQLite module only for queued delivery. Node.js 22.15 may print an `ExperimentalWarning` when SQLite loads. Queued delivery continues normally.

```ts
import { httpSink, startCollector } from 'opentelemetry-typescript/collector';

const endpoint = 'https://collector.example.org';
const collector = await startCollector({
  sink: httpSink({ endpoint, gzip: true }),
  queue: {
    path: 'orders.sqlite',
    destination: endpoint,
    capacity: 1000,
    maxBytes: 256 * 1024 * 1024,
    retryDelayMs: 1000,
    onPartialSuccess: (signal, result) => console.warn(signal, result.rejected),
  },
  redactKeys: ['customer.email'],
  onError: (error) => console.error(error),
});

console.log(collector.queue?.stats());
```

### Acknowledgement and storage

The collector validates, processes and redacts each batch before storing its Protobuf payload. Successful ingestion means SQLite committed the processed batch locally with a write-ahead log and full synchronization. The receiver reports local validation rejections immediately. The queue tracks subsequent upstream results separately.

Use a dedicated file and a single collector per queue. Keep the database and its journal together on persistent local storage. New files use mode 0600. Store the directory on an encrypted volume for sensitive data. Each batch incurs a synchronous local transaction, so disk latency affects ingestion. Capacity counts ready, in-flight and permanently failed batches. The byte budget covers serialized payloads. Allow extra space for SQLite pages, indexes and the journal.

The defaults are 1,000 batches and 256 MiB. When space runs out the collector returns HTTP 503 with Retry-After or gRPC UNAVAILABLE. A single batch larger than the entire byte budget receives HTTP 413 or gRPC RESOURCE_EXHAUSTED. Earlier commits stay in the queue.

### Recovery

- The queue runs one ordered delivery loop per signal. A retrying trace batch holds subsequent trace batches while metrics and logs continue. After the transport finishes its own attempts, retryable failures use exponential backoff with jitter and respect server delays. The queue persists retry times across restarts.
- Choose a stable `destination` identifier per upstream. The CLI uses the exact `--forward` URL. The database stores its digest and checks it on reopen while retained batches exist. Credentials belong in transport headers. A queue with retained data resumes with the same destination identifier.
- Successful delivery removes the batch. Partial success is terminal and increments the rejected item count. A crash after upstream processing but before the local deletion can result in duplicates. Design downstream processing for at-least-once delivery.
- A permanent `DeliveryError` holds the batch for manual retry and lets later batches proceed. Ordinary sink exceptions trigger retries. After correcting the cause, call `collector.queue?.retryFailed()` or start once with `--retry-failed`. The method returns the number of batches released. Damaged payloads stay held for inspection.
- Shutdown waits for current delivery attempts within the collector grace period. Pending and unfinished batches remain available on the next start.

### Monitoring

`collector.queue?.stats()` and the `/metrics` route expose queue state. Prometheus series use the prefix `otelcol_exporter_queue_`.

| Suffix | Measurement |
| --- | --- |
| `size`, `capacity` | Retained batches and configured count limit |
| `bytes`, `capacity_bytes` | Retained payload bytes and configured byte limit |
| `failed` | Held batches included in size |
| `delivered_total`, `rejected_total` | Upstream acceptance and partial rejection in spans, metric points and log records |
| `retries_total`, `enqueue_failures_total` | Scheduled queue retries and unsuccessful writes |

Gauges reflect the current database. Counters start at zero for each collector process. The [upstream resiliency guide](https://opentelemetry.io/docs/collector/resiliency/) explains the persistent queue pattern.

## Compatibility checks

A forced-termination test recovers all three signals after local acknowledgement while the upstream still holds the requests open. The local tests exercise official JavaScript exporters for each signal over all three transports. Four upstream JSON fixtures cover traces, metrics, logs and events. The optional Go check runs each through the Go Collector data model in both directions, normalizing empty span status and empty negative histogram buckets. The [third-party notices](THIRD_PARTY_NOTICES.md) identify the exact source revision.
