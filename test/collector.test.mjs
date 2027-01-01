import test from 'node:test';
import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import { readFileSync } from 'node:fs';
import { BinaryReader } from '@bufbuild/protobuf/wire';
import {
  startCollector,
  batchJson,
  encodeBatch,
  decodeBatch,
  decodeResponse,
  httpSink,
  grpcSink,
  memorySink,
  DeliveryError,
} from 'opentelemetry-typescript';

const fixture = (name) =>
  JSON.parse(readFileSync(new URL('./fixtures/' + name + '.json', import.meta.url)));
const log = (data) => ({ resourceLogs: [{ scopeLogs: [{ logRecords: data }] }] });
const asBatch = (signal, data) => decodeBatch(signal, Buffer.from(JSON.stringify(data)), 'json');
const logs = asBatch('logs', log([{ body: { stringValue: 'one' } }]));
async function start(t, options) {
  const collector = await startCollector({ port: 0, ...options });
  t.after(() => collector.close());
  return collector;
}
const post = (c, path, body, headers = {}) =>
  fetch(c.url + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body,
  });

test('OTLP JSON preserves unquoted nanoseconds, nested bytes and ignores unknown fields', () => {
  const data = log([
    {
      timeUnixNano: 'timestamp',
      body: { bytesValue: 'AP8=' },
      future: { spanId: 'unrelated' },
      severity_number: 21,
    },
  ]);
  const bytes = Buffer.from(JSON.stringify(data).replace('"timestamp"', '18446744073709551615'));
  const parsed = batchJson(decodeBatch('logs', bytes, 'json')).resourceLogs[0].scopeLogs[0]
    .logRecords[0];
  assert.equal(parsed.timeUnixNano, '18446744073709551615');
  assert.equal(parsed.body.bytesValue, 'AP8=');
  assert.equal(parsed.future, undefined);
  assert.equal(parsed.severityNumber, undefined);
});

test('HTTP routing, auth, compression and compressed and decoded size bounds', async (t) => {
  const c = await start(t, { maxRequestBytes: 128, bearerToken: 'abc' });
  assert.equal((await fetch(c.url + '/healthz')).status, 200);
  assert.equal((await post(c, '/v1/logs', '{}')).status, 401);
  const auth = { authorization: 'Bearer abc' };
  assert.equal((await fetch(c.url + '/v1/logs', { headers: auth })).status, 405);
  assert.equal((await post(c, '/v1/other', '{}', auth)).status, 404);
  assert.equal(
    (await post(c, '/v1/logs', '{}', { ...auth, 'content-type': 'text/plain' })).status,
    415,
  );
  assert.equal(
    (await post(c, '/v1/logs', '{}', { ...auth, 'content-encoding': 'br' })).status,
    415,
  );
  assert.equal((await post(c, '/v1/logs', 'x'.repeat(129), auth)).status, 413);
  const gz = { ...auth, 'content-encoding': 'gzip' };
  assert.equal((await post(c, '/v1/logs', gzipSync(' '.repeat(5000)), gz)).status, 413);
  assert.equal((await post(c, '/v1/logs', 'broken', gz)).status, 400);
  const ok = await post(c, '/v1/logs', gzipSync('{}'), gz);
  assert.equal(ok.status, 200);
  assert.deepEqual(await ok.json(), {});
  assert.equal(c.batches.length, 0);
  assert.equal((await fetch(c.url + '/metrics')).status, 401);
  assert.match(
    await (await fetch(c.url + '/metrics', { headers: auth })).text(),
    /otelcol_failures_total\{signal="logs"\} [1-9]/,
  );
});

test('Malformed messages return google.rpc.Status in the request encoding', async (t) => {
  const c = await start(t);
  for (const data of [
    '{',
    'null',
    '[]',
    JSON.stringify(log([{ severityNumber: 'SEVERITY_NUMBER_INFO' }])),
    JSON.stringify(log([{ traceId: 'xyz' }])),
    JSON.stringify(log([{ body: { intValue: '1', stringValue: 'x' } }])),
  ]) {
    const res = await post(c, '/v1/logs', data);
    assert.equal(res.status, 400, data);
    assert.equal((await res.json()).code, 3);
  }
  const res = await post(c, '/v1/logs', Buffer.of(0xff), {
    'content-type': 'application/x-protobuf',
  });
  assert.equal(res.status, 400);
  assert.equal(res.headers.get('content-type'), 'application/x-protobuf');
  const reader = new BinaryReader(new Uint8Array(await res.arrayBuffer()));
  assert.equal(reader.uint32(), 8);
  assert.equal(reader.int32(), 3);
  assert.equal(reader.uint32(), 18);
  assert.match(reader.string(), /Invalid OTLP/);
});

for (const encoding of ['json', 'protobuf'])
  test(
    encoding + ' partial success keeps valid spans, rejects invalid IDs and records exact counts',
    async (t) => {
      const c = await start(t);
      const data = fixture('trace');
      const spans = data.resourceSpans[0].scopeSpans[0].spans;
      spans.push({ ...spans[0], traceId: '0'.repeat(32) }, { ...spans[0], spanId: 'ff' });
      const response = await post(c, '/v1/traces', encodeBatch(asBatch('traces', data), encoding), {
        'content-type':
          encoding === 'json' ? 'application/json; charset=utf-8' : 'application/x-protobuf',
      });
      assert.equal(response.status, 200);
      const result = decodeResponse(
        'traces',
        new Uint8Array(await response.arrayBuffer()),
        encoding,
      );
      assert.equal(result.rejected, 2);
      assert.match(result.message, /Invalid/);
      assert.deepEqual(c.stats().traces, {
        requests: 1,
        accepted: 1,
        rejected: 2,
        filtered: 0,
        failures: 0,
      });
      assert.equal(c.batches[0].request.resourceSpans[0].scopeSpans[0].spans.length, 1);
    },
  );

test('gRPC enforces auth and propagates downstream partial acceptance once', async (t) => {
  let calls = 0;
  const c = await start(t, {
    grpcPort: 0,
    bearerToken: 'abc',
    sink: () => {
      calls++;
      return { rejected: 1, message: 'storage limit' };
    },
  });
  const denied = grpcSink({ address: c.grpcAddress });
  const client = grpcSink({ address: c.grpcAddress, headers: { authorization: 'Bearer abc' } });
  t.after(() => {
    denied.close();
    client.close();
  });
  await assert.rejects(denied.write(logs), (err) => err instanceof DeliveryError && !err.retryable);
  assert.deepEqual(await client.write(logs), { rejected: 1, message: 'storage limit' });
  assert.equal(calls, 1);
  assert.equal(c.stats().logs.rejected, 1);
});

test('chained collectors propagate partial success and filter before forwarding', async (t) => {
  let calls = 0;
  const output = await start(t, {
    sink: (batch) => {
      calls++;
      assert.equal(batch.request.resourceLogs[0].scopeLogs[0].logRecords.length, 2);
      return { rejected: 1, message: 'quota' };
    },
  });
  const c = await start(t, {
    minimumSeverity: 9,
    sink: httpSink({ endpoint: output.url, gzip: true }),
  });
  const result = await httpSink({ endpoint: c.url, encoding: 'json' })(
    asBatch('logs', log([{ severityNumber: 5 }, { severityNumber: 9 }, { severityNumber: 17 }])),
  );
  assert.deepEqual(result, { rejected: 1, message: 'quota' });
  assert.equal(calls, 1);
  assert.deepEqual(c.stats().logs, {
    requests: 1,
    accepted: 1,
    rejected: 1,
    filtered: 1,
    failures: 0,
  });
});

test('backpressure returns 503 while shutdown drains the pending write', async (t) => {
  const gate = Promise.withResolvers(),
    started = Promise.withResolvers();
  const c = await start(t, {
    maxConcurrentRequests: 1,
    sink: async () => {
      started.resolve();
      await gate.promise;
    },
  });
  const send = () => post(c, '/v1/logs', encodeBatch(logs, 'json'));
  const first = send();
  await started.promise;
  const second = await send();
  assert.equal(second.status, 503);
  assert.equal(second.headers.get('retry-after'), '1');
  const close = c.close();
  assert.equal(close, c.close());
  gate.resolve();
  assert.equal((await first).status, 200);
  await close;
  assert.equal(c.stats().logs.accepted, 1);
});

test('bounded memory sink snapshots inputs and permits clearing', () => {
  const m = memorySink(1);
  m.write(logs);
  m.write(asBatch('traces', fixture('trace')));
  assert.equal(m.batches.length, 1);
  assert.equal(m.batches[0].signal, 'traces');
  assert.notEqual(m.batches[0], logs);
  m.clear();
  assert.equal(m.batches.length, 0);
});

test('HTTP exporter preserves URL prefixes, honors Retry-After, stops on permanent errors', async () => {
  for (const code of [408, 429, 502, 503, 504, 400, 401, 403, 500, 501, 307]) {
    let calls = 0;
    const write = httpSink({
      endpoint: 'https://example.test/otel?env=dev',
      fetch: async (url, init) => {
        assert.equal(url.href, 'https://example.test/otel/v1/logs?env=dev');
        assert.equal(init.redirect, 'manual');
        return ++calls === 1
          ? new Response(null, { status: code, headers: { 'retry-after': '0' } })
          : new Response(null);
      },
    });
    if ([408, 429, 502, 503, 504].includes(code)) {
      assert.equal((await write(logs)).rejected, 0);
      assert.equal(calls, 2);
    } else {
      await assert.rejects(write(logs), (e) => !e.retryable);
      assert.equal(calls, 1);
    }
  }
});

test('response size, parse failures and retry budget are enforced', async () => {
  for (const response of [
    () => new Response(Buffer.alloc(6)),
    () => new Response(Buffer.of(255)),
    () => new Response(null, { status: 503, headers: { 'retry-after': '120' } }),
  ]) {
    let attempts = 0;
    const write = httpSink({
      maxResponseBytes: 5,
      fetch: async () => {
        attempts++;
        return response();
      },
    });
    await assert.rejects(write(logs), DeliveryError);
    assert.equal(attempts, 1);
  }
});

test('export errors remain observable locally and private on the wire', async (t) => {
  const causes = [];
  const c = await start(t, {
    sink() {
      throw new Error('private details');
    },
    onError: (e) => causes.push(e),
  });
  const res = await post(c, '/v1/logs', encodeBatch(logs, 'json'));
  assert.equal(res.status, 503);
  assert.doesNotMatch(await res.text(), /private details/);
  assert.equal(causes[0].message, 'private details');
});

test('point-level validation preserves good buckets, zero values and missing-value markers', async (t) => {
  const c = await start(t);
  const data = fixture('metrics');
  const metrics = data.resourceMetrics[0].scopeMetrics[0].metrics;
  const gauge = metrics[1].gauge.dataPoints;
  gauge.push(
    { timeUnixNano: '1', asInt: '0' },
    { timeUnixNano: '1', flags: 1 },
    { timeUnixNano: '1' },
  );
  metrics[0].sum.dataPoints.push({ startTimeUnixNano: '10', timeUnixNano: '1', asDouble: 1 });
  const hist = metrics[2].histogram.dataPoints;
  hist.push(
    { timeUnixNano: '1', count: '5', sum: 4 },
    { timeUnixNano: '1', count: '1', bucketCounts: ['2'] },
    { timeUnixNano: '1', count: '1', explicitBounds: [1, 1], bucketCounts: ['0', '0', '1'] },
  );
  metrics[3].exponentialHistogram.dataPoints.push({
    timeUnixNano: '1',
    count: '2',
    zeroCount: '3',
  });
  metrics.push({
    name: 'latency',
    summary: {
      dataPoints: [
        {
          timeUnixNano: '1',
          count: '1',
          quantileValues: [
            { quantile: 0.9, value: 2 },
            { quantile: 0.5, value: 1 },
          ],
        },
      ],
    },
  });
  const result = await httpSink({ endpoint: c.url })(asBatch('metrics', data));
  assert.equal(result.rejected, 6);
  assert.equal(c.stats().metrics.accepted, 7);
  const accepted = batchJson(c.batches[0]).resourceMetrics[0].scopeMetrics[0].metrics;
  assert.equal(accepted.length, 4);
  assert.equal(accepted[1].gauge.dataPoints[1].asInt, '0');
  assert.equal(accepted[2].histogram.dataPoints.length, 2);
});

test('metric timestamps and temporality follow the aggregation type', async (t) => {
  const c = await start(t);
  const gauge = {
    startTimeUnixNano: '10',
    timeUnixNano: '1',
    asInt: '0',
    exemplars: [{ timeUnixNano: '1' }, { timeUnixNano: '1', asDouble: 0 }],
  };
  const metrics = [
    {
      name: 'load',
      gauge: { dataPoints: [gauge, { asDouble: 42 }, { timeUnixNano: '0', flags: 1 }] },
    },
    {
      name: 'requests',
      sum: {
        dataPoints: [
          { timeUnixNano: '1', asDouble: 3 },
          { timeUnixNano: '2', asInt: '2' },
        ],
      },
    },
    {
      name: 'latency',
      histogram: { aggregationTemporality: 0, dataPoints: [{ timeUnixNano: '1' }] },
    },
    {
      name: 'size',
      exponentialHistogram: { aggregationTemporality: 3, dataPoints: [{ timeUnixNano: '1' }] },
    },
    { name: 'price', summary: { dataPoints: [{ timeUnixNano: '1', count: '0' }, {}] } },
  ];
  const batch = asBatch('metrics', { resourceMetrics: [{ scopeMetrics: [{ metrics }] }] });
  for (const encoding of ['json', 'protobuf']) {
    const result = await httpSink({ endpoint: c.url, encoding })(batch);
    assert.equal(result.rejected, 7);
    const accepted = c.batches.at(-1).request.resourceMetrics[0].scopeMetrics[0].metrics;
    assert.deepEqual(
      accepted.map((metric) => metric.name),
      ['load', 'price'],
    );
    const [point] = accepted[0].data.value.dataPoints;
    assert.equal(point.value.value, 0n);
    assert.deepEqual(
      point.exemplars.map((exemplar) => exemplar.value.value),
      [0],
    );
  }
  assert.equal(c.stats().metrics.accepted, 4);
  assert.equal(c.stats().metrics.rejected, 14);
});

test('log records remain useful when optional correlation ids are invalid', async (t) => {
  const c = await start(t);
  await httpSink({ endpoint: c.url })(
    asBatch(
      'logs',
      log([{ traceId: 'ff', spanId: '00'.repeat(8), body: { stringValue: 'saved' } }]),
    ),
  );
  const record = batchJson(c.batches[0]).resourceLogs[0].scopeLogs[0].logRecords[0];
  assert.equal(record.traceId, undefined);
  assert.equal(record.spanId, undefined);
  assert.equal(record.body.stringValue, 'saved');
});

test('gRPC resource exhaustion retries only with valid server retry guidance', async (t) => {
  const { Server, ServerCredentials, Metadata, status } = await import('@grpc/grpc-js');
  const { BinaryWriter } = await import('@bufbuild/protobuf/wire');
  const server = new Server();
  const identity = (x) => x;
  let calls = 0;
  let guidance;
  server.addService(
    {
      Export: {
        path: '/opentelemetry.proto.collector.logs.v1.LogsService/Export',
        requestStream: false,
        responseStream: false,
        requestSerialize: identity,
        requestDeserialize: identity,
        responseSerialize: identity,
        responseDeserialize: identity,
      },
    },
    {
      Export(_call, done) {
        if (++calls > 1) return done(null, Buffer.alloc(0));
        const metadata = new Metadata();
        if (guidance) metadata.set('grpc-status-details-bin', guidance);
        done({ code: status.RESOURCE_EXHAUSTED, details: 'slow down', metadata });
      },
    },
  );
  const port = await new Promise((resolve, reject) =>
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (e, p) =>
      e ? reject(e) : resolve(p),
    ),
  );
  const client = grpcSink({ address: '127.0.0.1:' + port, maxAttempts: 2 });
  t.after(() => {
    client.close();
    server.forceShutdown();
  });
  await assert.rejects(client.write(logs), (e) => !e.retryable);
  assert.equal(calls, 1);
  calls = 0;
  const duration = new BinaryWriter().uint32(16).int32(1000000).finish();
  const retry = new BinaryWriter().uint32(10).bytes(duration).finish();
  const detail = new BinaryWriter()
    .uint32(10)
    .string('type.googleapis.com/google.rpc.RetryInfo')
    .uint32(18)
    .bytes(retry)
    .finish();
  guidance = Buffer.from(
    new BinaryWriter().uint32(8).int32(status.RESOURCE_EXHAUSTED).uint32(26).bytes(detail).finish(),
  );
  assert.equal((await client.write(logs)).rejected, 0);
  assert.equal(calls, 2);
});

test('collector drains a pending sink even if its client disconnects', async (t) => {
  const gate = Promise.withResolvers(),
    started = Promise.withResolvers();
  const c = await start(t, {
    sink: async () => {
      started.resolve();
      await gate.promise;
    },
  });
  const controller = new AbortController();
  const request = fetch(c.url + '/v1/logs', {
    method: 'POST',
    body: encodeBatch(logs, 'json'),
    headers: { 'content-type': 'application/json' },
    signal: controller.signal,
  });
  await started.promise;
  controller.abort();
  await assert.rejects(request);
  const closed = c.close();
  const result = await Promise.race([
    closed.then(() => true),
    new Promise((resolve) => setTimeout(() => resolve(false), 25)),
  ]);
  gate.resolve();
  await closed;
  assert.equal(result, false);
  assert.equal(c.stats().logs.accepted, 1);
});

test('HTTP exporter cancellation interrupts a pending response and stops retries', async () => {
  const controller = new AbortController();
  const reading = Promise.withResolvers();
  const body = new ReadableStream(
    {
      pull() {
        reading.resolve();
      },
    },
    { highWaterMark: 0 },
  );
  let calls = 0;
  const write = httpSink({
    signal: controller.signal,
    fetch: async () => {
      calls++;
      return new Response(body);
    },
  });
  const result = write(logs);
  await reading.promise;
  const reason = new Error('shutting down');
  controller.abort(reason);
  await assert.rejects(result, (error) => error === reason);
  assert.equal(body.locked, false);
  await assert.rejects(write(logs), (error) => error === reason);
  assert.equal(calls, 1);
});

test('readiness follows delivery failures and recovery independently of liveness', async t => {
  let failing = true;
  const c = await start(t, { readinessFailureThreshold: 2, sink() { if (failing) throw new Error('offline'); } });
  const send = () => post(c, '/v1/logs', JSON.stringify(log([{}])));
  await send();
  assert.equal((await fetch(c.url + '/readyz')).status, 200);
  await send();
  assert.equal((await fetch(c.url + '/readyz')).status, 503);
  assert.equal((await fetch(c.url + '/healthz')).status, 200);
  failing = false;
  await send();
  const result = await (await fetch(c.url + '/readyz')).json();
  assert.equal(result.ready, true);
  assert.equal(result.consecutiveFailures, 0);
  assert.ok(Date.parse(result.lastSuccessfulExport));
});
