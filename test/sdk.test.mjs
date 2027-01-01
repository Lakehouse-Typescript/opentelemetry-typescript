import test from 'node:test';
import { AggregationType } from '@opentelemetry/sdk-metrics';
import assert from 'node:assert/strict';
import { setImmediate as nextTurn, setTimeout as delay } from 'node:timers/promises';
import {
  createTelemetry,
  extract,
  trace,
  logs,
  metrics,
  memorySink,
  batchJson,
  countItems,
  decodeBatch,
  encodeResponse,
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
function processorPoints(sink, name) {
  return sink.batches
    .filter((b) => b.signal === 'metrics')
    .flatMap((b) => batchJson(b).resourceMetrics)
    .flatMap((r) => r.scopeMetrics)
    .flatMap((s) => s.metrics)
    .filter((m) => m.name === 'otel.sdk.processor.' + name)
    .flatMap((m) => m.sum.dataPoints)
    .map((p) => [p.attributes.find((a) => a.key === 'error.type')?.value.stringValue, p.asDouble]);
}

test('processor metrics account for every span and log dropped from a full queue', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({
    env: {},
    sink: sink.write,
    processorMetrics: true,
    maxQueueSize: 4,
    maxBatchSize: 2,
  });
  for (let i = 0; i < 17; i++) {
    sdk.tracer.startSpan('burst').end();
    sdk.logger.emit({ body: i });
  }
  await sdk.shutdown();
  for (const [signal, kind] of [
    ['traces', 'span'],
    ['logs', 'log'],
  ]) {
    const sent = sink.batches
      .filter((b) => b.signal === signal)
      .reduce((n, b) => n + countItems(b), 0);
    assert.ok(sent > 0 && sent < 17);
    assert.deepEqual(processorPoints(sink, kind + '.queue.capacity'), [[undefined, 4]]);
    assert.deepEqual(
      processorPoints(sink, kind + '.processed').filter(([error]) => error),
      [['queue_full', 17 - sent]],
    );
  }
});

test('processor metrics distinguish exporter errors from sampling and queue loss', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({
    env: {},
    processorMetrics: true,
    sampleRatio: 0,
    sink: (batch) => {
      if (batch.signal === 'logs') throw new TypeError('offline');
      return sink.write(batch);
    },
  });
  sdk.tracer.startSpan('unsampled').end();
  sdk.logger.emit({ body: 'failed' });
  await assert.rejects(sdk.forceFlush(), /offline/);
  await sdk.shutdown();
  assert.deepEqual(processorPoints(sink, 'span.processed'), []);
  assert.deepEqual(processorPoints(sink, 'log.processed').at(-1), ['TypeError', 1]);
});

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

test('a shared batch limit keeps delta histograms within the collector request budget', async (t) => {
  const collector = await startCollector({ port: 0, maxRequestBytes: 4096 });
  t.after(() => collector.close());
  const sdk = createTelemetry({
    env: {},
    signals: ['metrics'],
    endpoint: collector.url,
    metricTemporality: 'delta',
    maxBatchSize: 2,
  });
  const duration = sdk.meter.createHistogram('duration');
  for (let i = 0; i < 5; i++) {
    duration.record(i + 1, { route: 'x'.repeat(800) + i });
  }
  try {
    await sdk.forceFlush();
  } finally {
    await sdk.shutdown();
  }
  assert.deepEqual(collector.batches.map(countItems), [2, 2, 1]);
  const points = collector.batches.flatMap(
    (batch) => batchJson(batch).resourceMetrics[0].scopeMetrics[0].metrics[0].histogram.dataPoints,
  );
  assert.deepEqual(
    points.map((point) => point.sum),
    [1, 2, 3, 4, 5],
  );
  assert.equal(new Set(points.map((point) => point.timeUnixNano)).size, 1);
});

test('metrics use an independent point limit and keep one request by default', async () => {
  for (const [options, expected] of [
    [{}, [5]],
    [{ maxBatchSize: 1, maxMetricBatchSize: 2 }, [2, 2, 1]],
  ]) {
    const sink = memorySink();
    const sdk = createTelemetry({ ...options, env: {}, sink: sink.write });
    const counter = sdk.meter.createCounter('requests');
    const gauge = sdk.meterProvider.getMeter('cache').createGauge('entries');
    for (let i = 0; i < 3; i++) {
      counter.add(1, { i });
    }
    gauge.record(1, { region: 'us' });
    gauge.record(2, { region: 'eu' });
    sdk.logger.emit({ body: 'first' });
    sdk.logger.emit({ body: 'second' });
    await sdk.shutdown();
    const sizes = (signal) => sink.batches.filter((b) => b.signal === signal).map(countItems);
    assert.deepEqual(sizes('metrics'), expected);
    assert.deepEqual(sizes('logs'), options.maxBatchSize ? [1, 1] : [2]);
  }
});

test('OTLP exponential histogram defaults keep explicit views, exemplars and counters independent', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({
    sink: sink.write,
    env: {
      OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION:
        'BASE2_EXPONENTIAL_BUCKET_HISTOGRAM',
      OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE: 'delta',
    },
    views: [
      {
        instrumentName: 'fixed',
        aggregation: {
          type: AggregationType.EXPLICIT_BUCKET_HISTOGRAM,
          options: { boundaries: [0.5, 1] },
        },
      },
    ],
  });
  const duration = sdk.meter.createHistogram('duration', { unit: 's' });
  duration.record(0.25);
  sdk.meter.createHistogram('fixed').record(0.75);
  sdk.createExemplarHistogram('linked', { unit: 's', boundaries: [1] }).record(1);
  sdk.meter.createCounter('orders').add(3);
  await sdk.forceFlush();
  duration.record(2);
  await sdk.shutdown();

  const [first, second] = sink.batches.map((batch) => {
    const groups = batchJson(batch).resourceMetrics[0].scopeMetrics;
    return Object.fromEntries(groups.flatMap((group) => group.metrics.map((m) => [m.name, m])));
  });
  assert.deepEqual(first.fixed.histogram.dataPoints[0].bucketCounts, ['0', '1', '0']);
  assert.deepEqual(first.linked.histogram.dataPoints[0].bucketCounts, ['1', '0']);
  assert.equal(first.orders.sum.dataPoints[0].asDouble, 3);
  const one = first.duration.exponentialHistogram;
  const two = second.duration.exponentialHistogram;
  assert.equal(one.aggregationTemporality, 1);
  assert.equal(two.aggregationTemporality, 1);
  assert.equal(two.dataPoints[0].startTimeUnixNano, one.dataPoints[0].timeUnixNano);
  assert.deepEqual(one.dataPoints[0].positive.bucketCounts, ['1']);
  assert.deepEqual(two.dataPoints[0].positive.bucketCounts, ['1']);
  assert.equal(one.dataPoints[0].sum, 0.25);
  assert.equal(two.dataPoints[0].sum, 2);
});

test('histogram settings honor programmatic overrides and explicit instrument advice', async () => {
  const explicit = 'explicit_bucket_histogram';
  const exponential = 'base2_exponential_bucket_histogram';
  for (const [setting, option, expected] of [
    [undefined, undefined, 'histogram'],
    ['unknown', undefined, 'histogram'],
    [explicit, exponential, 'exponentialHistogram'],
    [exponential, explicit, 'histogram'],
  ]) {
    const sink = memorySink();
    const sdk = createTelemetry({
      env: { OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION: setting },
      metricHistogramAggregation: option,
      sink: sink.write,
    });
    sdk.meter.createHistogram('size', { advice: { explicitBucketBoundaries: [2, 4] } }).record(3);
    await sdk.shutdown();
    const metric = batchJson(sink.batches[0]).resourceMetrics[0].scopeMetrics[0].metrics[0];
    const point = metric[expected].dataPoints[0];
    assert.equal(point.sum, 3);
    if (expected === 'histogram') {
      assert.deepEqual(point.explicitBounds, [2, 4]);
    }
  }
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

test('a pending trace does not block the next log batch during shutdown', async () => {
  const gate = Promise.withResolvers();
  const seen = [];
  const sdk = createTelemetry({
    env: {},
    maxBatchSize: 1,
    sink: async ({ signal }) => {
      seen.push(signal);
      if (signal === 'traces') await gate.promise;
    },
  });
  sdk.tracer.startSpan('pending').end();
  sdk.logger.emit({ body: 'first' });
  sdk.logger.emit({ body: 'second' });
  let closed = false;
  const shutdown = sdk.shutdown().then(() => (closed = true));
  try {
    await nextTurn();
    assert.deepEqual([...seen], ['traces', 'logs', 'logs']);
    assert.equal(closed, false);
  } finally {
    gate.resolve();
    await shutdown;
  }
});

test('trace bursts bound outstanding exports and drain every batch on flush and shutdown', async (t) => {
  for (const limit of [undefined, 2]) {
    const gate = Promise.withResolvers();
    const seen = [];
    let active = 0;
    let peak = 0;
    const send = t.mock.method(globalThis, 'fetch', async (_url, { body }) => {
      const batch = decodeBatch('traces', body, 'protobuf');
      const span = batch.request.resourceSpans[0].scopeSpans[0].spans[0];
      seen.push(span.name);
      peak = Math.max(peak, ++active);
      await gate.promise;
      active--;
      return new Response(null);
    });
    const sdk = createTelemetry({
      env: {},
      maxBatchSize: 1,
      maxConcurrentTraceExports: limit,
    });
    for (let i = 0; i < 40; i++) sdk.tracer.startSpan(String(i)).end();
    const draining = limit ? sdk.forceFlush() : sdk.shutdown();
    try {
      await nextTurn();
      assert.equal(active, limit ?? 16);
    } finally {
      gate.resolve();
      await draining;
      await sdk.shutdown();
      send.mock.restore();
    }
    assert.equal(peak, limit ?? 16);
    assert.deepEqual(
      seen,
      Array.from({ length: 40 }, (_, i) => String(i)),
    );
  }
});

test('a trace batch that expires in the queue is never sent', async (t) => {
  const gate = Promise.withResolvers();
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const send = t.mock.method(globalThis, 'fetch', async () => {
    await gate.promise;
    return new Response(null);
  });
  const sdk = createTelemetry({
    env: { OTEL_BSP_EXPORT_TIMEOUT: '30000' },
    maxBatchSize: 1,
    maxConcurrentTraceExports: 1,
  });
  sdk.tracer.startSpan('in flight').end();
  sdk.tracer.startSpan('waiting').end();
  const stop = sdk.shutdown();
  await nextTurn();
  now += 30001;
  gate.resolve();
  await assert.rejects(stop, /timed out waiting for an export slot/);
  assert.equal(send.mock.callCount(), 1);
});

test('failed and partially accepted exports release their slots and report once', async (t) => {
  const seen = [];
  const errors = [];
  const partial = [];
  t.mock.method(globalThis, 'fetch', async (_url, { body }) => {
    const batch = decodeBatch('traces', body, 'protobuf');
    const name = batch.request.resourceSpans[0].scopeSpans[0].spans[0].name;
    seen.push(name);
    if (name === 'bad') return new Response(null, { status: 400 });
    if (name === 'partial')
      return new Response(encodeResponse('traces', 'protobuf', { rejected: 1, message: 'quota' }));
    return new Response(null);
  });
  const sdk = createTelemetry({
    env: {},
    maxBatchSize: 1,
    maxConcurrentTraceExports: 1,
    onError: (signal, error) => errors.push([signal, error.message]),
    onPartialSuccess: (signal, result) => partial.push([signal, result]),
  });
  for (const name of ['bad', 'partial', 'ok']) sdk.tracer.startSpan(name).end();
  await assert.rejects(sdk.shutdown(), /HTTP 400/);
  assert.deepEqual(seen, ['bad', 'partial', 'ok']);
  assert.deepEqual(errors, [['traces', 'OTLP request returned HTTP 400']]);
  assert.deepEqual(partial, [['traces', { rejected: 1, message: 'quota' }]]);
});

test('disabled SDK is quiet and invalid configuration fails early', async () => {
  const sdk = createTelemetry({
    env: {
      OTEL_SDK_DISABLED: 'true',
      OTEL_RESOURCE_ATTRIBUTES: 'invalid',
      OTEL_EXPORTER_OTLP_ENDPOINT: 'invalid',
      OTEL_TRACES_SAMPLER: 'invalid',
      OTEL_BLRP_SCHEDULE_DELAY: '0',
      OTEL_METRIC_EXPORT_INTERVAL: '0',
    },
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
    { maxMetricBatchSize: 0 },
    { maxMetricBatchSize: 1.5 },
    { signals: ['metrics'], maxBatchSize: -1 },
    { maxQueueSize: 1, maxBatchSize: 3 },
    { maxConcurrentTraceExports: 0 },
    { maxConcurrentTraceExports: 1.5 },
    { protocol: 'invalid' },
    { timeoutMs: -1 },
    { endpoint: 'file:///tmp/destination' },
  ]) {
    assert.throws(() => createTelemetry({ ...options, env: {} }));
  }
});

test('active and queued traces time out while the transport is blocked', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const gate = Promise.withResolvers();
  const errors = [];
  const send = t.mock.method(globalThis, 'fetch', async () => {
    await gate.promise;
    return new Response(null);
  });
  const sdk = createTelemetry({
    env: { OTEL_BSP_EXPORT_TIMEOUT: '100', OTEL_EXPORTER_OTLP_TIMEOUT: '10000' },
    maxBatchSize: 1,
    maxConcurrentTraceExports: 1,
    onError: (_signal, error) => errors.push(error.message),
  });
  sdk.tracer.startSpan('active').end();
  sdk.tracer.startSpan('waiting').end();
  const stop = sdk.shutdown();
  const rejected = assert.rejects(stop, /timed out/);
  await nextTurn();
  try {
    assert.equal(send.mock.callCount(), 1);
    t.mock.timers.tick(100);
    await nextTurn();
    assert.deepEqual(errors.sort(), [
      'OTLP traces export timed out after 100 ms',
      'Trace batch timed out waiting for an export slot',
    ]);
    assert.equal(send.mock.calls[0].arguments[1].signal.aborted, true);
  } finally {
    gate.resolve();
    await rejected;
  }
  assert.equal(send.mock.callCount(), 1);
});

test('disabled signals ignore their own settings while enabled signals still export', async () => {
  const sink = memorySink();
  const logsOnly = createTelemetry({
    maxMetricBatchSize: 0,
    env: {
      OTEL_TRACES_EXPORTER: 'none',
      OTEL_TRACES_SAMPLER: 'invalid',
      OTEL_BSP_MAX_QUEUE_SIZE: '0',
      OTEL_METRICS_EXPORTER: 'none',
      OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE: 'invalid',
      OTEL_METRIC_EXPORT_INTERVAL: '0',
    },
    sink: sink.write,
  });
  logsOnly.logger.emit({ body: 'ok' });
  await logsOnly.shutdown();
  const tracesOnly = createTelemetry({
    env: {
      OTEL_LOGS_EXPORTER: 'none',
      OTEL_BLRP_SCHEDULE_DELAY: '0',
      OTEL_METRICS_EXPORTER: 'none',
    },
    sink: sink.write,
  });
  tracesOnly.tracer.startSpan('ok').end();
  await tracesOnly.shutdown();
  assert.deepEqual(
    sink.batches.map((b) => b.signal),
    ['logs', 'traces'],
  );
});

test('instrumentation preserves thrown values even when error details are unreadable', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ env: {}, sink: sink.write });
  const unreadable = Object.create(null);
  const broken = Object.defineProperty(new Error('error'), 'stack', {
    get() {
      throw new Error('unreadable');
    },
  });
  for (const failure of [unreadable, broken]) {
    await assert.rejects(
      sdk.withSpan('failure', () => {
        throw failure;
      }),
      (error) => error === failure,
    );
  }
  await sdk.shutdown();
  assert.deepEqual(
    spans(sink).map((s) => s.status.code),
    [SpanStatusCode.ERROR, SpanStatusCode.ERROR],
  );

  const bad = createTelemetry({
    env: {},
    sink: () => {
      throw unreadable;
    },
  });
  bad.logger.emit({ body: 'failed' });
  await assert.rejects(bad.shutdown(), (error) => error.cause === unreadable);
});

test('shutdown bounds custom exports per signal and ignores late results', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const errors = [];
  const partial = [];
  const gates = new Map();
  const sdk = createTelemetry({
    env: {
      OTEL_BSP_EXPORT_TIMEOUT: '100',
      OTEL_BLRP_EXPORT_TIMEOUT: '200',
      OTEL_METRIC_EXPORT_TIMEOUT: '300',
    },
    sink: ({ signal }) => {
      const gate = Promise.withResolvers();
      gates.set(signal, gate);
      return gate.promise;
    },
    onError: (signal, error) => errors.push([signal, error.message]),
    onPartialSuccess: (signal) => partial.push(signal),
  });
  sdk.tracer.startSpan('pending').end();
  sdk.logger.emit({ body: 'pending' });
  sdk.meter.createCounter('pending').add(1);
  const stop = assert.rejects(sdk.shutdown(), /traces export timed out/);
  await nextTurn();
  assert.equal(gates.size, 3);
  for (const [i, signal] of ['traces', 'logs', 'metrics'].entries()) {
    t.mock.timers.tick(100);
    await nextTurn();
    assert.equal(errors.length, i + 1);
    assert.deepEqual(errors[i], [
      signal,
      'OTLP ' + signal + ' export timed out after ' + (i + 1) * 100 + ' ms',
    ]);
  }
  await stop;
  gates.get('traces').resolve({ rejected: 1, message: 'late' });
  gates.get('logs').reject(new Error('late'));
  gates.get('metrics').resolve();
  await nextTurn();
  assert.equal(errors.length, 3);
  assert.deepEqual(partial, []);
});

test('a queued trace receives only the remaining export budget and releases its slot', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const first = Promise.withResolvers();
  const second = Promise.withResolvers();
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (_url, { signal }) => {
    requests.push(signal);
    if (requests.length === 1) await first.promise;
    if (requests.length === 2) await second.promise;
    return new Response(null);
  });
  const sdk = createTelemetry({
    env: { OTEL_BSP_EXPORT_TIMEOUT: '100' },
    maxBatchSize: 1,
    maxConcurrentTraceExports: 1,
  });
  sdk.tracer.startSpan('first').end();
  sdk.tracer.startSpan('second').end();
  const flush = assert.rejects(sdk.forceFlush(), /traces export timed out/);
  await nextTurn();
  now += 70;
  t.mock.timers.tick(70);
  first.resolve();
  await nextTurn();
  assert.equal(requests.length, 2);
  t.mock.timers.tick(29);
  assert.equal(requests[1].aborted, false);
  t.mock.timers.tick(1);
  await flush;
  assert.equal(requests[0].aborted, false);
  assert.equal(requests[1].aborted, true);
  sdk.tracer.startSpan('third').end();
  await sdk.shutdown();
  assert.equal(requests.length, 3);
  second.resolve();
});
