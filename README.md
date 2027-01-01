# OpenTelemetry TypeScript

Follow a request across services and see which operation produced a log entry. The Node.js SDK sends traces, metrics and logs to the collector over OTLP using HTTP or gRPC.

Node.js 22.15+ · [`opentelemetry-typescript` on npm](https://www.npmjs.com/package/opentelemetry-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Try the bundled [checkout example](examples/checkout.mjs). It records one order and sends the results to a temporary collector on a free local port.

```sh
npm install opentelemetry-typescript
node node_modules/opentelemetry-typescript/examples/checkout.mjs
```

The `accepted` column shows two spans, one log and metric points for the order and the SDK processors. The example enables `processorMetrics` so you can inspect queue capacity and delivery counts. In the JSON, the `Reserved inventory` log has the same span ID as the `reserve` span and the customer email appears as `[REDACTED]`.

## Start a collector

To redact authorization data and customer email addresses, pass both keys to `--redact`.

```sh
npx opentelemetry serve --redact authorization --redact customer.email
```

The collector listens on `127.0.0.1:4318` for HTTP and `127.0.0.1:4317` for gRPC. It writes one JSON line per batch to stdout and diagnostics to stderr.

In a second terminal, send a sample and check the counters.

```sh
npx opentelemetry demo --endpoint http://127.0.0.1:4318
curl --fail http://127.0.0.1:4318/healthz
curl --fail http://127.0.0.1:4318/metrics
```

`/healthz` returns `{"status":"ok"}` while the collector is live. Use `/readyz` for traffic routing. It returns HTTP 503 during shutdown, when the persistent queue is full, or after `readinessFailureThreshold` consecutive failed or partially rejected deliveries (default 3). A successful delivery resets the failure count. The JSON includes `consecutiveFailures`, `lastSuccessfulExport` in UTC and `queueUtilization` as a fraction. In `/metrics`, look for `otelcol_accepted_total` with the labels `traces`, `metrics` and `logs`. Send another sample to see each counter rise.

Use `Ctrl+C` to drain requests and close the listeners. Run `npx opentelemetry --help` for all options.

## Command line

Run `npx opentelemetry --help` to see available options. Run `npx opentelemetry --version` to check the installed version.

Use `serve --file telemetry.jsonl` to keep the captured batches for `replay`. The [vector search walkthrough](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/traced-search.md) connects an individual request to its timing measurements.

[Trace Node.js HTTP and fetch](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md#trace-nodejs-http-and-fetch) · [Capture and replay](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md#capture-and-replay) · [Forward telemetry](https://github.com/Lakehouse-Typescript/opentelemetry-typescript/blob/main/GUIDE.md#forward-to-an-upstream-endpoint) · [Notices](THIRD_PARTY_NOTICES.md)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/checkout.mjs). Compare the accepted traces, metrics and logs in the checkout report.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `opentelemetry`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `opentelemetry` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/opentelemetry" --version
```
