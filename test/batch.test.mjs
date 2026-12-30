import { strict as assert } from 'node:assert';
import test from 'node:test';
import {
  createBatch,
  createAttributes,
  batchJson,
  encodeBatch,
  decodeBatch,
} from 'opentelemetry-typescript';
import { createBatch as protocolBatch } from 'opentelemetry-typescript/protocol';

const observed = 1798550000000000001n;
const traceId = Buffer.from('1234567890abcdef1234567890abcdef', 'hex');
const spanId = traceId.subarray(5, 13);

test('native batches agree with OTLP JSON and protobuf across all three signals', () => {
  assert.equal(createBatch, protocolBatch);
  const attributes = createAttributes({
    id: -(1n << 63n),
    high: (1n << 63n) - 1n,
    city: '東京',
    fare: 0,
    sampled: false,
    signature: spanId,
  });
  const ids = { traceId, spanId };
  const traces = createBatch('traces', {
    resourceSpans: [
      {
        scopeSpans: [
          {
            spans: [
              {
                ...ids,
                attributes,
                name: 'quote',
                kind: 2,
                startTimeUnixNano: observed,
                endTimeUnixNano: observed + 1n,
              },
            ],
          },
        ],
      },
    ],
  });
  const logs = createBatch('logs', {
    resourceLogs: [
      {
        scopeLogs: [
          {
            logRecords: [
              {
                ...ids,
                attributes,
                timeUnixNano: observed,
                body: { value: { case: 'stringValue', value: 'fare' } },
              },
            ],
          },
        ],
      },
    ],
  });
  const metrics = createBatch('metrics', {
    resourceMetrics: [
      {
        scopeMetrics: [
          {
            metrics: [
              {
                name: 'quotes',
                data: {
                  case: 'gauge',
                  value: {
                    dataPoints: [
                      {
                        timeUnixNano: observed,
                        value: { case: 'asInt', value: 9007199254740993n },
                        exemplars: [
                          {
                            ...ids,
                            timeUnixNano: observed,
                            value: { case: 'asDouble', value: 1.25 },
                          },
                        ],
                      },
                    ],
                  },
                },
              },
            ],
          },
        ],
      },
    ],
  });
  for (const batch of [traces, logs, metrics]) {
    const expected = batchJson(batch);
    for (const encoding of ['protobuf', 'json']) {
      const read = decodeBatch(batch.signal, encodeBatch(batch, encoding), encoding);
      assert.deepEqual(batchJson(read), expected);
    }
  }
  const span = batchJson(traces).resourceSpans[0].scopeSpans[0].spans[0];
  assert.equal(span.traceId, traceId.toString('hex'));
  assert.equal(span.spanId, spanId.toString('hex'));
  assert.equal(span.startTimeUnixNano, '1798550000000000001');
  assert.equal(span.endTimeUnixNano, '1798550000000000002');
  assert.deepEqual(JSON.parse(JSON.stringify(span.attributes)), [
    { key: 'id', value: { intValue: '-9223372036854775808' } },
    { key: 'high', value: { intValue: '9223372036854775807' } },
    { key: 'city', value: { stringValue: '東京' } },
    { key: 'fare', value: { doubleValue: 0 } },
    { key: 'sampled', value: { boolValue: false } },
    { key: 'signature', value: { bytesValue: spanId.toString('base64') } },
  ]);
});

test('signal and native attribute type errors surface before writing', () => {
  assert.deepEqual(createBatch('logs', { resourceLogs: [] }).request.resourceLogs, []);
  for (const init of [
    {},
    null,
    { resourceLogs: 0 },
    { resourceSpans: [] },
    { resourceLogs: [], resourceMetrics: [] },
  ])
    assert.throws(() => createBatch('logs', init), /resourceLogs/);
  assert.throws(() => createBatch('events', {}), /signal/);
  for (const value of [-(1n << 63n) - 1n, 1n << 63n])
    assert.throws(() => createAttributes({ value }), RangeError);
  for (const value of [null, undefined, [], {}, new Uint32Array(1)])
    assert.throws(() => createAttributes({ value }), TypeError);
});
