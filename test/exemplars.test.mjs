import test from 'node:test';
import assert from 'node:assert/strict';
import { setImmediate as nextTurn } from 'node:timers/promises';
import {
  batchJson,
  countItems,
  createTelemetry,
  decodeBatch,
  encodeBatch,
  memorySink,
  ROOT_CONTEXT,
  startCollector,
  trace,
  TraceFlags,
} from 'opentelemetry-typescript';

const options = { unit: 's', boundaries: [0.125, 0.5, 1], description: 'Order latency' };
function histograms(sink, name = 'order.duration') {
  return sink.batches
    .filter((b) => b.signal === 'metrics')
    .flatMap((b) =>
      b.request.resourceMetrics.flatMap((r) =>
        r.scopeMetrics.flatMap((s) =>
          s.metrics.filter((m) => m.name === name).map((m) => m.data.value),
        ),
      ),
    );
}

function checkLink(sample, expected) {
  assert.equal(Buffer.from(sample.traceId).toString('hex'), expected.traceId);
  assert.equal(Buffer.from(sample.spanId).toString('hex'), expected.spanId);
  assert.deepEqual(sample.filteredAttributes, []);
}

for (const protocol of ['http/protobuf', 'http/json', 'grpc']) {
  test('sampled histogram measurements reach the OTLP receiver via ' + protocol, async (t) => {
    const collector = await startCollector({ port: 0, grpcPort: 0 });
    t.after(() => collector.close());
    const sdk = createTelemetry({
      serviceName: 'shop',
      scope: 'orders',
      serviceVersion: '2.1',
      env: {},
      protocol,
      endpoint: protocol === 'grpc' ? 'http://' + collector.grpcAddress : collector.url,
    });
    const h = sdk.createExemplarHistogram('order.duration', options);
    const attrs = { route: '/orders', ok: true };
    h.record(0, attrs);
    attrs.route = '/changed';
    const expected = await sdk.withSpan('checkout', async (span) => {
      const labels = { ok: true, route: '/orders' };
      h.record(0.0625, labels);
      await nextTurn();
      for (const value of [0.125, 0.5, 1.25]) h.record(value, labels);
      h.record(0.03125, labels, ROOT_CONTEXT);
      sdk.meter.createHistogram('other.duration').record(1);
      return span.spanContext();
    });
    await sdk.shutdown();

    assert.equal(collector.stats().metrics.accepted, 2);
    const batch = collector.batches.find((b) => b.signal === 'metrics');
    const group = batch.request.resourceMetrics[0].scopeMetrics.find(
      (s) => s.metrics[0].name === 'order.duration',
    );
    assert.equal(group.scope.name, 'orders');
    assert.equal(group.scope.version, '2.1');
    const metric = group.metrics[0];
    assert.equal(metric.unit, 's');
    assert.equal(metric.description, options.description);
    const [histogram] = histograms(collector);
    assert.equal(histogram.dataPoints.length, 1);
    const point = histogram.dataPoints[0];
    assert.equal(point.count, 6n);
    assert.equal(point.min, 0);
    assert.equal(point.max, 1.25);
    assert.equal(point.sum, 1.96875);
    assert.deepEqual(point.explicitBounds, options.boundaries);
    assert.deepEqual(point.bucketCounts, [4n, 1n, 0n, 1n]);
    assert.deepEqual(
      point.attributes.map((a) => [a.key, a.value.value.value]),
      [
        ['ok', true],
        ['route', '/orders'],
      ],
    );
    assert.deepEqual(
      point.exemplars.map((x) => x.value.value),
      [0.125, 0.5, 1.25],
    );
    const span = collector.batches.find((b) => b.signal === 'traces').request.resourceSpans[0]
      .scopeSpans[0].spans[0];
    for (const sample of point.exemplars) {
      checkLink(sample, expected);
      assert.deepEqual(sample.traceId, span.traceId);
      assert.deepEqual(sample.spanId, span.spanId);
      assert.ok(
        point.startTimeUnixNano <= sample.timeUnixNano && sample.timeUnixNano <= point.timeUnixNano,
      );
      assert.ok(
        span.startTimeUnixNano <= sample.timeUnixNano &&
          sample.timeUnixNano <= span.endTimeUnixNano,
      );
    }
    assert.deepEqual(histograms(collector, 'other.duration')[0].dataPoints[0].exemplars, []);
    for (const encoding of ['json', 'protobuf']) {
      assert.deepEqual(
        batchJson(decodeBatch('metrics', encodeBatch(batch, encoding), encoding)),
        batchJson(batch),
      );
    }
  });
}

test('split histograms keep trace links on their own series and collection', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ env: {}, sink: sink.write, maxMetricBatchSize: 2 });
  // An ordinary histogram with the same scope and name shares the first batch.
  sdk.meter.createHistogram('order.duration').record(10);
  const duration = sdk.createExemplarHistogram('order.duration', options);
  const other = sdk.createExemplarHistogram('wait.duration', options);
  const parents = [];
  for (let i = 0; i < 4; i++) {
    await sdk.withSpan('order', (span) => {
      parents.push(span.spanContext());
      duration.record(i + 1, { i }, i === 1 ? ROOT_CONTEXT : undefined);
      if (i === 0) {
        other.record(0.5);
      }
    });
  }
  await sdk.forceFlush();
  await sdk.shutdown();

  const batches = sink.batches.filter((b) => b.signal === 'metrics');
  assert.deepEqual(batches.map(countItems), [2, 2, 2, 2, 2, 2]);
  const first = { batches: batches.slice(0, 3) };
  const [native, ...series] = histograms(first).flatMap((h) => h.dataPoints);
  assert.equal(native.sum, 10);
  assert.deepEqual(native.exemplars, []);
  assert.deepEqual(
    series.map((p) => p.sum),
    [1, 2, 3, 4],
  );
  for (const [i, point] of series.entries()) {
    assert.equal(point.exemplars.length, i === 1 ? 0 : 1);
    if (i !== 1) {
      checkLink(point.exemplars[0], parents[i]);
      assert.equal(point.exemplars[0].value.value, point.sum);
    }
  }
  checkLink(histograms(first, 'wait.duration')[0].dataPoints[0].exemplars[0], parents[0]);
  const second = { batches: batches.slice(3) };
  for (const name of ['order.duration', 'wait.duration']) {
    for (const histogram of histograms(second, name)) {
      for (const point of histogram.dataPoints) {
        assert.deepEqual(point.exemplars, []);
      }
    }
  }
});

test('concurrent and nested spans supply their own IDs, and an explicit context takes precedence', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ sink: sink.write, env: {} });
  const h = sdk.createExemplarHistogram('order.duration', options);
  const linked = await Promise.all(
    Array.from({ length: 16 }, (_, order) =>
      sdk.withSpan('order', async (parent) => {
        const saved = trace.setSpan(ROOT_CONTEXT, parent);
        return sdk.withSpan('child', async (child) => {
          await nextTurn();
          h.record(0.1, { order });
          h.record(1, { order }, saved);
          return [child.spanContext(), parent.spanContext()];
        });
      }),
    ),
  );
  await sdk.shutdown();
  const points = histograms(sink)[0].dataPoints;
  assert.equal(points.length, 16);
  for (const point of points) {
    const order = point.attributes[0].value.value.value;
    checkLink(point.exemplars[0], linked[order][0]);
    checkLink(point.exemplars[1], linked[order][1]);
  }
});

for (const mode of ['cumulative', 'delta', 'lowmemory']) {
  test(mode + ' exports an isolated snapshot and drains exemplars each collection', async () => {
    const sink = memorySink();
    const sdk = createTelemetry({ sink: sink.write, env: {}, metricTemporality: mode });
    const h = sdk.createExemplarHistogram('order.duration', options);
    const started = Promise.withResolvers();
    const gate = Promise.withResolvers();
    sdk.meter.createObservableGauge('temperature').addCallback(async (result) => {
      started.resolve();
      await gate.promise;
      result.observe(23);
    });
    await sdk.withSpan('sampled', () => h.record(1));
    const pending = sdk.forceFlush();
    await started.promise;
    h.record(0.25);
    gate.resolve();
    await pending;
    await sdk.shutdown();
    const [first, second] = histograms(sink);
    const a = first.dataPoints[0],
      b = second.dataPoints[0];
    assert.equal(first.aggregationTemporality, mode === 'cumulative' ? 2 : 1);
    assert.deepEqual(a.bucketCounts, [0n, 0n, 1n, 0n]);
    assert.equal(a.exemplars.length, 1);
    assert.equal(b.startTimeUnixNano, mode === 'cumulative' ? a.startTimeUnixNano : a.timeUnixNano);
    assert.equal(b.count, mode === 'cumulative' ? 2n : 1n);
    assert.equal(b.sum, mode === 'cumulative' ? 1.25 : 0.25);
    assert.deepEqual(b.exemplars, []);
  });
}

test('unsampled, absent and invalid contexts contribute measurements only', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ sink: sink.write, env: {}, sampleRatio: 0 });
  const h = sdk.createExemplarHistogram('order.duration', options);
  h.record(1);
  await sdk.withSpan('unsampled', () => h.record(2));
  h.record(
    3,
    {},
    trace.setSpanContext(ROOT_CONTEXT, {
      traceId: '0'.repeat(32),
      spanId: '1'.repeat(16),
      traceFlags: TraceFlags.SAMPLED,
    }),
  );
  await sdk.shutdown();
  const point = histograms(sink)[0].dataPoints[0];
  assert.equal(point.count, 3n);
  assert.equal(point.sum, 6);
  assert.deepEqual(point.exemplars, []);
});

test('series limit and bucket reservoirs bound the number of retained samples', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ sink: sink.write, env: {}, metricCardinalityLimit: 3 });
  const boundaries = [1];
  const h = sdk.createExemplarHistogram('order.duration', { unit: 's', boundaries });
  boundaries[0] = 100;
  assert.equal(h, sdk.createExemplarHistogram('ORDER.duration', { unit: 's', boundaries: [1] }));
  await sdk.withSpan('many', () => {
    for (let i = 0; i < 10000; i++) h.record(i % 2 ? 2 : 0, { i });
  });
  await sdk.shutdown();
  const points = histograms(sink)[0].dataPoints;
  assert.equal(points.length, 3);
  const overflow = points.find((p) => p.attributes[0].key === 'otel.metric.overflow');
  assert.equal(overflow.attributes.length, 1);
  assert.deepEqual(overflow.bucketCounts, [4999n, 4999n]);
  assert.deepEqual(
    overflow.exemplars.map((s) => s.value.value),
    [0, 2],
  );
});

test('invalid definitions and measurements leave the previous histogram intact', async () => {
  const sink = memorySink();
  const sdk = createTelemetry({ sink: sink.write, env: {} });
  for (const boundaries of [[1, 1], [2, 1], [NaN], [Infinity], undefined])
    assert.throws(
      () => sdk.createExemplarHistogram('order.duration', { unit: 's', boundaries }),
      /boundaries/,
    );
  assert.throws(() => sdk.createExemplarHistogram('1bad', options), /name/);
  assert.throws(() => sdk.createExemplarHistogram('valid', { ...options, unit: '' }), /unit/);
  const h = sdk.createExemplarHistogram('order.duration', options);
  assert.throws(
    () => sdk.createExemplarHistogram('order.duration', { ...options, unit: 'ms' }),
    /Conflicting/,
  );
  for (const invalid of [-1, NaN, Infinity, '1'])
    assert.throws(() => h.record(invalid), /measurement/);
  for (const attrs of [
    { bad: NaN },
    { labels: [] },
    { 'otel.metric.overflow': false },
    new Date(),
    null,
  ])
    assert.throws(() => h.record(1, attrs), /attribute|finite number/);
  h.record(0);
  await sdk.shutdown();
  assert.equal(histograms(sink)[0].dataPoints[0].count, 1n);
});

test('disabling metrics and shutting down leave instruments inactive', async () => {
  for (const env of [{ OTEL_METRICS_EXPORTER: 'none' }, { OTEL_SDK_DISABLED: 'true' }]) {
    const sink = memorySink();
    const sdk = createTelemetry({ sink: sink.write, env });
    const h = sdk.createExemplarHistogram('order.duration', options);
    h.record(1);
    await sdk.shutdown();
    h.record(2);
    assert.equal(sink.batches.length, 0);
  }
});
