# OpenTelemetry TypeScript — OTLP collector and Node.js SDK

Trace a request across services, count completed orders and connect a log entry to the span that produced it. The SDK and collector exchange traces, metrics and logs over OTLP/HTTP or OTLP/gRPC.

Node.js 22.15+ · [`opentelemetry-typescript` on npm](https://www.npmjs.com/package/opentelemetry-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the bundled [checkout example](examples/checkout.mjs) in your project.

```sh
npm install opentelemetry-typescript
node node_modules/opentelemetry-typescript/examples/checkout.mjs
```

The example starts a temporary collector on a free local port and records one order. Look for two spans, one metric point and one log. The log shares its span ID with the child span, and the collector replaces the customer email with `[REDACTED]`.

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

Use `Ctrl+C` to drain requests and close the listeners. Run `npx opentelemetry --help` for all options.

[Trace Node.js HTTP and fetch](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md#trace-nodejs-http-and-fetch) · [Capture and replay](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md#capture-and-replay) · [Forward telemetry](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md#forward-to-an-upstream-endpoint) · [Notices](THIRD_PARTY_NOTICES.md)
