import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createTelemetry,
  extract,
  trace,
  logs,
  metrics,
  memorySink,
  batchJson,
  countItems,
  startCollector,
  SpanStatusCode,
} from 'opentelemetry-typescript';

function spans(sink) {
  return sink.batches
    .filter((b) => b.signal === 'traces')
    .flatMap((b) =>
      batchJson(b).resourceSpans.flatMap((g) => g.scopeSpans.flatMap((s) => s.spans)),
    );
}
test('parallel async tasks keep parentage and failures preserve the thrown error', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ sink: sink.write, env: {} });
  const failure = new Error('out of stock');
  await Promise.all(
    Array.from({ length: 20 }, (_, i) =>
      sdk.withSpan('parent-' + i, async (outer) => {
        await delay(i % 4);
        await sdk.withSpan('child-' + i, async () => {
          await Promise.resolve();
          assert.equal(trace.getActiveSpan().spanContext().traceId, outer.spanContext().traceId);
        });
      }),
    ),
  );
  await assert.rejects(
    sdk.withSpan('failure', () => {
      throw failure;
    }),
    (err) => err === failure,
  );
  assert.equal(trace.getActiveSpan(), undefined);
  await sdk.shutdown();
  const data = spans(sink);
  assert.equal(data.length, 41);
  assert.equal(new Set(data.map((s) => s.traceId)).size, 21);
  const failed = data.find((s) => s.name === 'failure');
  assert.equal(failed.status.code, SpanStatusCode.ERROR);
  assert.equal(failed.events[0].name, 'exception');
});

test('parent-based sampling respects an incoming sampled parent even at ratio zero', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ sampleRatio: 0, sink: sink.write, env: {} });
  const parent = extract(
    new Headers({ traceparent: '00-1234567890abcdef1234567890abcdef-0011223344556677-01' }),
  );
  await sdk.withSpan('root', (s) => assert.equal(s.isRecording(), false));
  await sdk.withSpan('remote', (s) => assert.equal(s.isRecording(), true), {}, parent);
  await sdk.shutdown();
  assert.deepEqual(
    spans(sink).map((s) => s.name),
    ['remote'],
  );
});

test('global registration is exclusive, rolls back on conflicts, and is reusable', async () => {
  const sink = memorySink();
  const opts = { registerGlobals: true, sink: sink.write, env: {} };
  const first = createTelemetry(opts);
  assert.throws(() => createTelemetry(opts), /already registered/);
  trace.getTracer('global').startSpan('external').end();
  logs.getLogger('global').emit({ body: 'hello' });
  metrics.getMeter('global').createCounter('requests').add(1);
  await first.shutdown();
  assert.deepEqual(sink.batches.map((b) => b.signal).sort(), ['logs', 'metrics', 'traces']);
  await createTelemetry(opts).shutdown();
});

test('a separate SDK retains async context after another shuts down', async () => {
  const sink = memorySink();
  const one = createTelemetry({ sink: sink.write, env: {} });
  const two = createTelemetry({ sink: sink.write, env: {} });
  await one.shutdown();
  await two.withSpan('root', async (span) => {
    await Promise.resolve();
    assert.equal(trace.getActiveSpan(), span);
  });
  await two.shutdown();
});

test('resource precedence, batch sizing and per-signal opt-out', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({
    serviceName: 'orders',
    env: {
      OTEL_SERVICE_NAME: 'other',
      OTEL_RESOURCE_ATTRIBUTES: 'zone=west%20coast,service.name=default',
      OTEL_TRACES_EXPORTER: 'none',
      OTEL_BLRP_MAX_EXPORT_BATCH_SIZE: '2',
    },
    sink: sink.write,
  });
  sdk.tracer.startSpan('ignored').end();
  for (let i = 0; i < 5; i++) sdk.logger.emit({ body: i });
  await sdk.shutdown();
  assert.equal(sink.batches.length, 3);
  assert.equal(
    sink.batches.reduce((sum, b) => sum + countItems(b), 0),
    5,
  );
  for (const b of sink.batches) {
    assert.equal(b.signal, 'logs');
    assert.ok(countItems(b) <= 2);
    const attrs = batchJson(b).resourceLogs[0].resource.attributes;
    assert.equal(attrs.find((x) => x.key === 'zone').value.stringValue, 'west coast');
    assert.equal(attrs.find((x) => x.key === 'service.name').value.stringValue, 'orders');
  }
});

test('environment routes each signal independently and honors encoded headers', async (t) => {
  const a = await startCollector({ port: 0, bearerToken: 'key' });
  const b = await startCollector({ port: 0, grpcPort: 0 });
  t.after(() => Promise.all([a.close(), b.close()]));
  const sdk = createTelemetry({
    env: {
      OTEL_EXPORTER_OTLP_ENDPOINT: a.url,
      OTEL_EXPORTER_OTLP_HEADERS: 'authorization=Bearer%20key',
      OTEL_EXPORTER_OTLP_LOGS_ENDPOINT: b.url + '/v1/logs',
      OTEL_EXPORTER_OTLP_LOGS_PROTOCOL: 'http/json',
      OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: 'http://' + b.grpcAddress,
      OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: 'grpc',
    },
  });
  sdk.logger.emit({ body: 'ok' });
  sdk.tracer.startSpan('ok').end();
  sdk.meter.createGauge('temperature').record(4);
  await sdk.shutdown();
  assert.equal(a.stats().traces.accepted, 1);
  assert.equal(b.stats().logs.accepted, 1);
  assert.equal(b.stats().metrics.accepted, 1);
});

for (const mode of ['delta', 'cumulative', 'lowmemory'])
  test('metric temporality ' + mode, async () => {
    const sink = memorySink();
    const sdk = createTelemetry({ metricTemporality: mode, sink: sink.write, env: {} });
    const counter = sdk.meter.createCounter('requests');
    counter.add(2);
    await sdk.forceFlush();
    counter.add(3);
    await sdk.shutdown();
    const sums = sink.batches.map(
      (b) => batchJson(b).resourceMetrics[0].scopeMetrics[0].metrics[0].sum,
    );
    assert.equal(sums[1].aggregationTemporality, mode === 'cumulative' ? 2 : 1);
    assert.deepEqual(
      sums.map((sum) => sum.dataPoints[0].asDouble),
      [2, mode === 'cumulative' ? 5 : 3],
    );
  });

test('forceFlush and concurrent shutdown await exports and preserve error reporting', async () => {
  const gate = Promise.withResolvers();
  let attempts = 0;
  const sdk = createTelemetry({
    env: {},
    maxBatchSize: 1,
    sink: async () => {
      attempts++;
      await gate.promise;
    },
  });
  sdk.tracer.startSpan('pending').end();
  const flush = sdk.forceFlush();
  const stop = sdk.shutdown();
  assert.equal(stop, sdk.shutdown());
  assert.equal(await Promise.race([stop.then(() => false), delay(10, true)]), true);
  gate.resolve();
  await Promise.all([flush, stop]);
  assert.equal(attempts, 1);
  const errors = [];
  const bad = createTelemetry({
    env: {},
    sink: () => {
      throw Error('offline');
    },
    onError: (signal, e) => errors.push([signal, e.message]),
  });
  bad.logger.emit({ body: 'failure' });
  await assert.rejects(bad.forceFlush(), /offline/);
  await bad.shutdown();
  assert.deepEqual(errors, [['logs', 'offline']]);
});

test('disabled SDK is quiet and invalid configuration fails early', async () => {
  const sdk = createTelemetry({
    env: { OTEL_SDK_DISABLED: 'true', OTEL_EXPORTER_OTLP_ENDPOINT: 'invalid' },
    sink: () => assert.fail(),
  });
  sdk.tracer.startSpan('ignored').end();
  sdk.logger.emit({ body: 'ignored' });
  sdk.meter.createCounter('ignored').add(1);
  await sdk.shutdown();
  for (const options of [
    { serviceName: ' ' },
    { sampleRatio: -1 },
    { metricIntervalMs: 0 },
    { maxQueueSize: 1, maxBatchSize: 3 },
    { protocol: 'invalid' },
    { timeoutMs: -1 },
    { endpoint: 'file:///tmp/destination' },
  ]) {
    assert.throws(() => createTelemetry({ ...options, env: {} }));
  }
});
