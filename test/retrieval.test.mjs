import assert from 'node:assert/strict';
import test from 'node:test';
import { ProtobufTraceSerializer } from '@opentelemetry/otlp-transformer';
import { TracerProvider } from '@opentelemetry/sdk-trace';
import {
  createTelemetry,
  decodeBatch,
  encodeBatch,
  logs,
  memorySink,
  trace,
} from 'opentelemetry-typescript';
import { jsonTraceSerializer } from '../dist/trace-json.js';

test('a trace-only endpoint receives a single linked request with exact identifiers', async (t) => {
  const calls = [];
  t.mock.method(globalThis, 'fetch', async (url, { headers, body }) => {
    calls.push({ url: String(url), headers, body: JSON.parse(Buffer.from(body).toString()) });
    return Response.json({});
  });
  const sdk = createTelemetry({
    signals: ['traces'],
    serviceName: 'receipts',
    headers: { 'x-mlflow-experiment-id': '7' },
    env: {
      OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: 'http://localhost:5000/v1/traces',
      OTEL_EXPORTER_OTLP_TRACES_PROTOCOL: 'http/json',
      OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: 'unused',
      OTEL_BLRP_MAX_QUEUE_SIZE: 'unused',
    },
  });
  try {
    await sdk.withSpan('retrieve', async (root) => {
      root.setAttribute('snapshot.id', '9223372036854775807');
      await sdk.withSpan('read', (s) => s.setAttribute('row.count', 4));
      await Promise.resolve();
      await sdk.withSpan('embed', (s) =>
        s.setAttributes({ 'gen_ai.operation.name': 'embeddings', 'gen_ai.usage.input_tokens': 4 }),
      );
      await sdk.withSpan('search', (s) =>
        s.setAttributes({
          'receipt.id': '9007199254740993',
          'openinference.span.kind': 'RETRIEVER',
        }),
      );
      sdk.logger.emit({ body: 'remembered by the application' });
      sdk.meter.createCounter('requests').add(1);
    });
    await sdk.forceFlush();
  } finally {
    await sdk.shutdown();
  }
  assert.equal(calls.length, 1);
  const [{ url, headers, body }] = calls;
  assert.equal(url, 'http://localhost:5000/v1/traces');
  assert.equal(headers.get('x-mlflow-experiment-id'), '7');
  assert.equal(headers.get('content-type'), 'application/json');
  const spans = body.resourceSpans[0].scopeSpans[0].spans;
  const [read, embed, search, parent] = spans;
  assert.deepEqual(
    spans.map((s) => s.name),
    ['read', 'embed', 'search', 'retrieve'],
  );
  assert.match(parent.traceId, /^[0-9a-f]{32}$/);
  for (const child of [read, embed, search]) {
    assert.equal(child.traceId, parent.traceId);
    assert.equal(child.parentSpanId, parent.spanId);
    assert.match(child.startTimeUnixNano, /^\d{19}$/);
    assert.ok(BigInt(child.endTimeUnixNano) >= BigInt(child.startTimeUnixNano));
  }
  assert.deepEqual(parent.attributes[0].value, { stringValue: '9223372036854775807' });
  assert.deepEqual(search.attributes[0].value, { stringValue: '9007199254740993' });
  assert.deepEqual(embed.attributes[1].value, { intValue: '4' });
});

test('selected signals coexist with another global provider and respect environment exclusions', async (t) => {
  const traces = memorySink();
  const records = memorySink();
  const one = createTelemetry({
    env: {},
    signals: ['logs'],
    sink: records.write,
    registerGlobals: true,
  });
  t.after(() => one.shutdown());
  const two = createTelemetry({
    env: {},
    signals: ['traces'],
    sink: traces.write,
    registerGlobals: true,
  });
  t.after(() => two.shutdown());
  trace.getTracer('test').startSpan('keep').end();
  logs.getLogger('test').emit({ body: 'separate' });
  await two.shutdown();
  logs.getLogger('test').emit({ body: 'still active' });
  await one.shutdown();
  assert.deepEqual(
    traces.batches.map((b) => b.signal),
    ['traces'],
  );
  assert.equal(records.batches[0].request.resourceLogs[0].scopeLogs[0].logRecords.length, 2);
  for (const env of [{ OTEL_SDK_DISABLED: 'true' }, { OTEL_TRACES_EXPORTER: 'none' }]) {
    const disabled = createTelemetry({ signals: ['traces'], env, sink: traces.write });
    await disabled.withSpan('excluded', (s) => assert.equal(s.isRecording(), false));
    await disabled.shutdown();
  }
  assert.equal(traces.batches.length, 1);
  assert.throws(() => createTelemetry({ signals: ['trace'] }), /Unknown telemetry signal/);
});

test('direct OTLP JSON spans preserve protobuf values including links and event attributes', () => {
  const spans = [];
  const provider = new TracerProvider({
    spanProcessors: [
      {
        onStart() {},
        onEnd(span) {
          spans.push(span);
        },
        async forceFlush() {},
        async shutdown() {},
      },
    ],
  });
  const origin = provider.getTracer('source').startSpan('source');
  origin.end();
  const attrs = {
    numeric: [
      0,
      Number.MAX_SAFE_INTEGER,
      2 ** 53,
      -(2 ** 63),
      2 ** 63,
      1e-10,
      Infinity,
      -Infinity,
      NaN,
    ],
    literal: '{"intValue":2} and {"doubleValue":9007199254740992}',
    ids: ['9007199254740993', '9223372036854775807'],
  };
  const span = provider.getTracer('scorer').startSpan('rank', {
    attributes: attrs,
    links: [{ context: origin.spanContext(), attributes: attrs }],
    startTime: [1700000000, 123456789],
  });
  span.addEvent('ranked', attrs, [1700000000, 123456790]);
  span.end([1700000000, 123456791]);
  const expected = decodeBatch(
    'traces',
    ProtobufTraceSerializer.serializeRequest(spans),
    'protobuf',
  );
  const json = jsonTraceSerializer.serializeRequest(spans);
  const actual = decodeBatch('traces', json, 'json');
  assert.deepEqual(actual, expected);
  assert.deepEqual(encodeBatch(actual, 'protobuf'), encodeBatch(expected, 'protobuf'));
});
