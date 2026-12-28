import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { Client, status } from '@grpc/grpc-js';
import { decodeBatch, grpcSink, startCollector } from 'opentelemetry-typescript';
import { configuredSink } from '../dist/config.js';

const logs = decodeBatch(
  'logs',
  Buffer.from('{"resourceLogs":[{"scopeLogs":[{"logRecords":[{}]}]}]}'),
  'json',
);

test('closing a configured HTTP destination cancels response reads and future writes', async (t) => {
  const reading = Promise.withResolvers();
  const stream = new ReadableStream({ pull: () => reading.resolve() }, { highWaterMark: 0 });
  const fetch = t.mock.method(globalThis, 'fetch', async () => new Response(stream));
  const destination = configuredSink({}, {});
  const write = destination.write(logs);
  await reading.promise;
  destination.close();
  destination.close();
  await assert.rejects(write, { name: 'AbortError' });
  assert.equal(stream.locked, false);
  await assert.rejects(destination.write(logs), { name: 'AbortError' });
  assert.equal(fetch.mock.callCount(), 1);
});

test('closing HTTP and gRPC destinations interrupts retry waits', async (t) => {
  const fetch = t.mock.method(
    globalThis,
    'fetch',
    async () => new Response(null, { status: 503, headers: { 'retry-after': '5' } }),
  );
  const unary = t.mock.method(Client.prototype, 'makeUnaryRequest', (...args) => {
    queueMicrotask(() => args.at(-1)({ code: status.UNAVAILABLE }));
    return { cancel() {} };
  });
  for (const protocol of ['http/protobuf', 'grpc']) {
    const destination = configuredSink({ protocol }, {});
    const pending = destination.write(logs);
    await nextTurn();
    destination.close();
    await assert.rejects(pending, { name: 'AbortError' });
  }
  assert.equal(fetch.mock.callCount(), 1);
  assert.equal(unary.mock.callCount(), 1);
});

test('gRPC cancels an active call and preserves the caller’s abort reason', async (t) => {
  const started = Promise.withResolvers();
  const blocked = Promise.withResolvers();
  const collector = await startCollector({
    port: 0,
    grpcPort: 0,
    sink() {
      started.resolve();
      return blocked.promise;
    },
  });
  const controller = new AbortController();
  const client = grpcSink({ address: collector.grpcAddress, signal: controller.signal });
  t.after(async () => {
    blocked.resolve();
    client.close();
    await collector.close();
  });
  const pending = client.write(logs);
  await started.promise;
  const reason = new Error('stop delivery');
  controller.abort(reason);
  await assert.rejects(pending, (error) => error === reason);
  await assert.rejects(client.write(logs), (error) => error === reason);
  assert.equal(collector.stats().logs.requests, 1);
});
