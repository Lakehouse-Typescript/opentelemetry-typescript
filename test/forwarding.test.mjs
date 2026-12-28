import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { status } from '@grpc/grpc-js';
import {
  decodeBatch,
  DeliveryError,
  grpcSink,
  httpSink,
  startCollector,
} from 'opentelemetry-typescript';

const logs = decodeBatch(
  'logs',
  Buffer.from('{"resourceLogs":[{"scopeLogs":[{"logRecords":[{}]}]}]}'),
  'json',
);

async function clients(t, sink, maxAttempts) {
  const collector = await startCollector({ port: 0, grpcPort: 0, sink });
  const grpc = grpcSink({ address: collector.grpcAddress, maxAttempts });
  const http = httpSink({ endpoint: collector.url, maxAttempts });
  t.after(async () => {
    grpc.close();
    await collector.close();
  });
  return { http, grpc, collector };
}

test('forwarding preserves retry guidance in HTTP seconds and gRPC RetryInfo', async (t) => {
  let error;
  const { http, grpc } = await clients(
    t,
    () => {
      throw error;
    },
    1,
  );
  for (const [delay, httpMs, grpcMs] of [
    [12000.25, 13000, 12001],
    [0, 0, 0],
    [undefined, 1000, undefined],
    [-1, 1000, undefined],
    [NaN, 1000, undefined],
  ]) {
    error = new DeliveryError('private quota information', true, delay);
    await assert.rejects(http(logs), { retryable: true, retryAfterMs: httpMs });
    await assert.rejects(grpc.write(logs), (e) => {
      assert.equal(e.retryable, true);
      assert.equal(e.cause.code, status.UNAVAILABLE);
      assert.equal(e.retryAfterMs, grpcMs);
      assert.doesNotMatch(e.cause.details, /private/);
      return true;
    });
  }
  error = new DeliveryError('permanent', false, 5000);
  await assert.rejects(http(logs), { retryable: false, retryAfterMs: undefined });
  await assert.rejects(grpc.write(logs), { retryable: false, retryAfterMs: undefined });
});

test('impossible partial-success counts are terminal for both transports', async (t) => {
  let calls = 0;
  let rejected;
  const { http, grpc, collector } = await clients(
    t,
    () => {
      calls++;
      return { rejected, message: 'invalid acknowledgement' };
    },
    2,
  );
  for (rejected of [2, -1, 0.5, NaN]) {
    await assert.rejects(http(logs), { retryable: false, message: /HTTP 500/ });
    await assert.rejects(grpc.write(logs), (e) => !e.retryable && e.cause.code === status.INTERNAL);
  }
  assert.equal(calls, 8);
  assert.deepEqual(collector.stats().logs, {
    requests: 8,
    accepted: 0,
    rejected: 0,
    filtered: 0,
    failures: 8,
  });
});

test('a processor can add records while acknowledgements account for the original input', async (t) => {
  let rejected = 0;
  const collector = await startCollector({
    port: 0,
    processors: [
      ({ request }) => {
        const records = request.resourceLogs[0].scopeLogs[0].logRecords;
        records.push(structuredClone(records[0]));
      },
    ],
    sink: ({ request }) => {
      assert.equal(request.resourceLogs[0].scopeLogs[0].logRecords.length, 2);
      return { rejected, message: rejected ? 'quota' : '' };
    },
  });
  t.after(() => collector.close());
  const send = httpSink({ endpoint: collector.url });
  assert.deepEqual(await send(logs), { rejected: 0, message: '' });
  rejected = 2;
  assert.deepEqual(await send(logs), { rejected: 1, message: 'quota' });
  assert.deepEqual(collector.stats().logs, {
    requests: 2,
    accepted: 1,
    rejected: 1,
    filtered: 0,
    failures: 0,
  });
});

async function deliverOnce(t, sink) {
  const { openQueue } = await import('../dist/queue.js');
  const dir = await mkdtemp(join(tmpdir(), 'otel-forward-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'queue.sqlite');
  const errors = [];
  const partial = [];
  const queue = openQueue(
    { path, destination: 'test', onPartialSuccess: (_, result) => partial.push(result) },
    sink,
    (error) => errors.push(error),
  );
  try {
    queue.write(logs);
    queue.start();
    await nextTurn();
  } finally {
    await queue.stop();
    queue.close();
  }
  return { stats: queue.stats(), path, errors, partial };
}

test('queued partial-success diagnostics match the retained delivery counts', async (t) => {
  const { stats, errors, partial } = await deliverOnce(t, () => ({
    rejected: 5,
    message: 'quota',
  }));
  assert.equal(stats.size, 0);
  assert.equal(stats.delivered, 0);
  assert.equal(stats.rejected, 1);
  assert.deepEqual(partial, [{ rejected: 1, message: 'quota' }]);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].retryable, false);
});

test('queue persists fractional and very large retry delays as safe integer times', async (t) => {
  const { DatabaseSync } = await import('node:sqlite');
  for (const delay of [5000.5, Number.MAX_VALUE]) {
    const error = new DeliveryError('busy', true, delay);
    const earliest = Date.now() + Math.ceil(delay);
    const { stats, errors, path } = await deliverOnce(t, () => {
      throw error;
    });
    assert.deepEqual(errors, [error]);
    assert.equal(stats.retries, 1);
    const db = new DatabaseSync(path, { readOnly: true });
    try {
      const { due } = db.prepare('SELECT due FROM batches').get();
      assert.ok(Number.isSafeInteger(due));
      assert.ok(due >= Math.min(earliest, Number.MAX_SAFE_INTEGER));
    } finally {
      db.close();
    }
  }
});
