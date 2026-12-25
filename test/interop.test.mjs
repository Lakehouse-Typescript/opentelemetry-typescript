import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { TracerProvider, BatchSpanProcessor } from '@opentelemetry/sdk-trace';
import { MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { LoggerProvider, BatchLogRecordProcessor } from '@opentelemetry/sdk-logs';
import {
  createTelemetry,
  startCollector,
  decodeBatch,
  encodeBatch,
  batchJson,
  countItems,
  SeverityNumber,
  extract,
  trace,
  context,
  propagation,
} from 'opentelemetry-typescript';

for (const [fixture, signal] of Object.entries({
  trace: 'traces',
  metrics: 'metrics',
  logs: 'logs',
  events: 'logs',
})) {
  test('Upstream ' + fixture + ' fixture round-trips across both encodings', () => {
    const input = readFileSync(new URL('./fixtures/' + fixture + '.json', import.meta.url));
    const batch = decodeBatch(signal, input, 'json');
    assert.ok(countItems(batch) > 0);
    const binary = decodeBatch(signal, encodeBatch(batch, 'protobuf'), 'protobuf');
    assert.deepEqual(binary, batch);
    assert.deepEqual(decodeBatch(signal, encodeBatch(binary, 'json'), 'json'), batch);
    const json = batchJson(batch);
    if (signal === 'traces')
      assert.equal(
        json.resourceSpans[0].scopeSpans[0].spans[0].traceId,
        '5b8efff798038103d269b633813fc60c',
      );
    if (signal === 'metrics') assert.equal(countItems(batch), 4);
    if (fixture === 'events')
      assert.equal(json.resourceLogs[0].scopeLogs[0].logRecords[0].eventName, 'browser.page_view');
  });
}

for (const protocol of ['http/json', 'http/protobuf', 'grpc']) {
  test(
    protocol + ' with compression, auth, async context, all signals and enrichment',
    async (t) => {
      const c = await startCollector({
        port: 0,
        grpcPort: 0,
        bearerToken: 'secret',
        redactKeys: ['password'],
        resourceAttributes: { zone: 'west' },
      });
      t.after(() => c.close());
      const sdk = createTelemetry({
        serviceName: 'checkout',
        env: {},
        protocol,
        endpoint: protocol === 'grpc' ? 'http://' + c.grpcAddress : c.url,
        gzip: true,
        headers: { authorization: 'Bearer secret' },
      });
      const parent = extract({
        Traceparent: '00-1234567890abcdef1234567890abcdef-1234567890abcdef-01',
        baggage: 'a=two%20words',
        tracestate: 'tenant=alpha',
      });
      await sdk.withSpan(
        'outer',
        async (span) => {
          await Promise.resolve();
          assert.equal(propagation.getBaggage(context.active()).getEntry('a').value, 'two words');
          assert.equal(sdk.inject().tracestate, 'tenant=alpha');
          assert.equal(trace.getActiveSpan(), span);
          await sdk.withSpan('inner', async (span) => {
            span.addEvent('paid', { password: 'unsafe' });
            sdk.logger.emit({
              severityNumber: SeverityNumber.INFO,
              body: { Password: 'unsafe', ok: true },
            });
            await Promise.resolve();
            assert.equal(trace.getActiveSpan(), span);
          });
          sdk.meter.createCounter('orders').add(3);
          sdk.meter.createHistogram('latency').record(7);
        },
        {},
        parent,
      );
      await sdk.shutdown();
      assert.equal(c.stats().metrics.accepted, 2);
      assert.equal(c.stats().traces.accepted, 2);
      assert.equal(c.stats().logs.accepted, 1);
      const read = (signal) => batchJson(c.batches.find((b) => b.signal === signal));
      const group = read('traces').resourceSpans[0];
      const [child, outer] = group.scopeSpans[0].spans;
      assert.equal(outer.parentSpanId, '1234567890abcdef');
      assert.equal(outer.traceId, '1234567890abcdef1234567890abcdef');
      assert.equal(child.parentSpanId, outer.spanId);
      assert.equal(
        group.resource.attributes.find((a) => a.key === 'zone').value.stringValue,
        'west',
      );
      const log = read('logs').resourceLogs[0].scopeLogs[0].logRecords[0];
      assert.equal(log.spanId, child.spanId);
      assert.equal(log.traceId, outer.traceId);
      const json = JSON.stringify(c.batches.map(batchJson));
      assert.doesNotMatch(json, /unsafe/);
      assert.match(json, /REDACTED/);
    },
  );
}

for (const transport of ['grpc', 'http', 'proto']) {
  test('Official JS ' + transport + ' exporters deliver directly to collector', async (t) => {
    const c = await startCollector({ port: 0, grpcPort: 0 });
    t.after(() => c.close());
    const load = (name) => import('@opentelemetry/exporter-' + name + '-otlp-' + transport);
    const [{ OTLPTraceExporter }, { OTLPMetricExporter }, { OTLPLogExporter }] = await Promise.all(
      ['trace', 'metrics', 'logs'].map(load),
    );
    const config = (signal) => ({
      url: transport === 'grpc' ? 'http://' + c.grpcAddress : c.url + '/v1/' + signal,
      timeoutMillis: 3000,
    });
    const tracer = new TracerProvider({
      spanProcessors: [
        new BatchSpanProcessor({ exporter: new OTLPTraceExporter(config('traces')) }),
      ],
    });
    const meter = new MeterProvider({
      readers: [
        new PeriodicExportingMetricReader({ exporter: new OTLPMetricExporter(config('metrics')) }),
      ],
    });
    const logger = new LoggerProvider({
      processors: [new BatchLogRecordProcessor({ exporter: new OTLPLogExporter(config('logs')) })],
    });
    tracer.getTracer('direct').startSpan('hello').end();
    meter.getMeter('direct').createCounter('calls').add(2);
    logger.getLogger('direct').emit({ body: 'direct' });
    await Promise.all([tracer.shutdown(), meter.shutdown(), logger.shutdown()]);
    for (const stats of Object.values(c.stats())) assert.equal(stats.accepted, 1);
  });
}
