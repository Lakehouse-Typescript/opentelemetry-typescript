import test from 'node:test';
import assert from 'node:assert/strict';
import {
  batchJson,
  decodeBatch,
  decodeJsonLine,
  decodeResponse,
  encodeBatch,
} from 'opentelemetry-typescript/protocol';

const logs = (record) => `{"resourceLogs":[{"scopeLogs":[{"logRecords":[${record}]}]}]}`;
const decode = (signal, text) => decodeBatch(signal, Buffer.from(text), 'json');
const jsonRecord = (batch) => batchJson(batch).resourceLogs[0].scopeLogs[0].logRecords[0];

test('integer source tokens retain their precision in requests, captures and binary round trips', () => {
  const text = logs(`{
    "timeUnixNano": 1.8446744073709551615e19,
    "observedTimeUnixNano": 1700000000123456789.0,
    "body": {"intValue": "-92233720368547758080e-1"},
    "droppedAttributesCount": "42.000"
  }`);
  const batch = decode('logs', text);
  for (const input of [
    batch,
    decodeJsonLine(`{"signal":"logs","data":${text}}`),
    decodeBatch('logs', encodeBatch(batch, 'protobuf'), 'protobuf'),
  ]) {
    const record = jsonRecord(input);
    assert.equal(record.timeUnixNano, '18446744073709551615');
    assert.equal(record.observedTimeUnixNano, '1700000000123456789');
    assert.equal(record.body.intValue, '-9223372036854775808');
    assert.equal(record.droppedAttributesCount, 42);
  }
});

test('histogram counts support quoted and unquoted exponents alongside floating bounds', () => {
  const histogram = (counts) => `{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
    {"histogram":{"dataPoints":[{"bucketCounts":[${counts}],"explicitBounds":[-0.5,1.25]}]}}
  ]}]}]}`;
  const batch = decode('metrics', histogram('9007199254740993, "1.23e+2", 42e-0'));
  const metric = batchJson(batch).resourceMetrics[0].scopeMetrics[0].metrics[0];
  assert.deepEqual(metric.histogram.dataPoints[0].bucketCounts, ['9007199254740993', '123', '42']);
  assert.deepEqual(metric.histogram.dataPoints[0].explicitBounds, [-0.5, 1.25]);
  assert.throws(() => decode('metrics', histogram('"1e-1"')));
});

test('integer fields reject nondecimal, fractional and out-of-range values', () => {
  for (const value of [
    '"0x10"',
    '" "',
    '"1.23e1"',
    '"9223372036854775808"',
    '-9223372036854775809',
    '0.99999999999999999999',
    '1e-9000',
    '"1e1000000000"',
    '1e1000000000',
  ]) {
    assert.throws(() => decode('logs', logs(`{"body":{"intValue":${value}}}`)), value);
  }
  assert.throws(() => decode('logs', logs('{"timeUnixNano":"-1"}')));
  assert.throws(() => decode('logs', logs('{"droppedAttributesCount":"1.00000000000000001"}')));
  assert.equal(
    jsonRecord(decode('logs', logs('{"body":{"intValue":"0e999999"}}'))).body.intValue,
    '0',
  );
});

test('unquoted numbers keep their JSON type for text, identifiers, enums and doubles', () => {
  for (const field of [
    '"severityText":9223372036854775807',
    '"traceId":12345678901234567890123456789012',
    '"body":{"stringValue":9007199254740993}',
    '"severityNumber":"1"',
    '"severityNumber":1.00000000000000001',
  ]) {
    assert.throws(() => decode('logs', logs(`{${field}}`)), field);
  }
  const record = jsonRecord(
    decode('logs', logs('{"severityNumber":9e0,"body":{"doubleValue":1e20}}')),
  );
  assert.equal(record.severityNumber, 9);
  assert.equal(record.body.doubleValue, 1e20);
});

test('JSON responses use OTLP field names and exact integer rules', () => {
  const response = (text) => decodeResponse('logs', Buffer.from(text), 'json');
  assert.deepEqual(response('{"partial_success":{"rejected_log_records":"2"}}'), {
    rejected: 0,
    message: '',
  });
  assert.deepEqual(
    response(`{"partialSuccess":{
    "rejectedLogRecords":"2e1","rejected_log_records":"9",
    "errorMessage":"busy","error_message":"unknown","future":{"spanId":"invalid"}
  }}`),
    { rejected: 20, message: 'busy' },
  );
  for (const count of ['-1', '"0x10"', '"1e16"', '2.0000000000000000001']) {
    assert.throws(() => response(`{"partialSuccess":{"rejectedLogRecords":${count}}}`));
  }
});

test('OTLP JSON and capture replay preserve negative zero in scalars and repeated bounds', async () => {
  const { jsonLine } = await import('opentelemetry-typescript');
  const input = decode(
    'metrics',
    `{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
      {"name":"temperature","gauge":{"dataPoints":[{"asDouble":-0},{"asDouble":0}]}},
      {"name":"levels","histogram":{"dataPoints":[{"explicitBounds":[-1,-0,1]}]}}
    ]}]}]}`,
  );
  for (const batch of [
    decodeBatch('metrics', encodeBatch(input, 'json'), 'json'),
    decodeJsonLine(jsonLine(input)),
  ]) {
    const [gauge, histogram] = batchJson(batch).resourceMetrics[0].scopeMetrics[0].metrics;
    assert.deepEqual(
      gauge.gauge.dataPoints.map((p) => p.asDouble),
      [-0, 0],
    );
    assert.deepEqual(histogram.histogram.dataPoints[0].explicitBounds, [-1, -0, 1]);
  }
  const data = decode('logs', logs('{"severityText":"-0","body":{"doubleValue":-0}}'));
  const record = jsonRecord(decodeJsonLine(jsonLine(data)));
  assert.equal(record.body.doubleValue, -0);
  assert.equal(record.severityText, '-0');
});

test('fileSink snapshots each pending write and keeps working across serialization failures', async (t) => {
  const { mkdtemp, readFile, rm } = await import('node:fs/promises');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { fileSink } = await import('opentelemetry-typescript');
  const dir = await mkdtemp(join(tmpdir(), 'otel-capture-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'events.ndjson');
  const write = fileSink(path);
  const batch = decode('logs', logs('{"body":{"stringValue":"first"}}'));
  const record = batch.request.resourceLogs[0].scopeLogs[0].logRecords[0];
  const first = write(batch);
  const invalid = write({
    signal: 'logs',
    get request() {
      throw new Error('bad record');
    },
  });
  record.body.value.value = 'second';
  const second = write(batch);
  record.body.value.value = 'changed again';
  await Promise.all([first, assert.rejects(invalid, /bad record/), second]);
  const lines = (await readFile(path, 'utf8')).trimEnd().split('\n');
  assert.deepEqual(
    lines.map((line) => jsonRecord(decodeJsonLine(line)).body.stringValue),
    ['first', 'second'],
  );
});
