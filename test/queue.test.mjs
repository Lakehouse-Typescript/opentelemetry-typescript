import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, stat, readdir } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { setImmediate as nextTurn, setTimeout as delay } from 'node:timers/promises';
import { createInterface } from 'node:readline';
import {
  startCollector,
  DeliveryError,
  batchJson,
  decodeBatch,
  encodeBatch,
  grpcSink,
  httpSink,
} from 'opentelemetry-typescript';

const log = (body = 'one') =>
  decodeBatch(
    'logs',
    Buffer.from(
      JSON.stringify({
        resourceLogs: [
          {
            scopeLogs: [
              {
                logRecords: [
                  {
                    timeUnixNano: '18446744073709551615',
                    body: { stringValue: body },
                    attributes: [
                      { key: 'api-key', value: { stringValue: 'never-store-this-value' } },
                    ],
                  },
                ],
              },
            ],
          },
        ],
      }),
    ),
    'json',
  );
const body = (batch) =>
  batchJson(batch).resourceLogs[0].scopeLogs[0].logRecords[0].body.stringValue;
const put = (collector, batch = log()) =>
  httpSink({ endpoint: collector.url, maxAttempts: 1 })(batch);
const trace = decodeBatch('traces', await readFile('test/fixtures/trace.json'), 'json');
const points = decodeBatch('metrics', await readFile('test/fixtures/metrics.json'), 'json');

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'otel-queue-'));
  const path = join(dir, 'buffer.sqlite');
  const servers = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    await rm(dir, { recursive: true, force: true });
  });
  const start = async (sink, queue = {}, options = {}) => {
    const server = await startCollector({
      port: 0,
      sink,
      queue: { path, destination: 'orders', retryDelayMs: 10, ...queue },
      ...options,
    });
    servers.push(server);
    return server;
  };
  return { start, path, dir };
}
async function until(predicate, what) {
  const deadline = Date.now() + 10000;
  while (!(await predicate())) {
    if (Date.now() >= deadline) assert.fail('Timed out waiting for ' + what);
    await delay(10);
  }
}

test('commits before ack, redacts before disk, applies count and byte limits and frees space', async (t) => {
  const { start, path, dir } = await fixture(t);
  const gate = Promise.withResolvers();
  const seen = [];
  const c = await start(
    async (batch) => {
      seen.push(batch);
      await gate.promise;
    },
    { capacity: 1 },
    { redactKeys: ['api-key'], grpcPort: 0 },
  );
  t.after(() => gate.resolve());
  await put(c);
  await until(() => seen.length === 1, 'forwarding');
  assert.equal((await stat(path)).mode & 0o077, 0);
  const files = await readdir(dir);
  assert.ok(files.includes('buffer.sqlite-wal'));
  for (const file of files) {
    const bytes = await readFile(join(dir, file));
    assert.equal(bytes.includes('never-store-this-value'), false);
  }
  assert.match(JSON.stringify(batchJson(seen[0])), /REDACTED/);
  await assert.rejects(put(c), (e) => e.retryable && e.retryAfterMs === 1000);
  const client = grpcSink({ address: c.grpcAddress, maxAttempts: 1 });
  t.after(() => client.close());
  await assert.rejects(client.write(trace), (e) => e.retryable && e.cause.code === 14);
  assert.equal(c.queue.stats().enqueueFailures, 2);
  assert.equal(c.stats().logs.accepted, 1);
  const metrics = await (await fetch(c.url + '/metrics')).text();
  assert.match(metrics, /otelcol_exporter_queue_size 1\n/);
  assert.match(metrics, /otelcol_exporter_queue_enqueue_failures_total 2\n/);
  gate.resolve();
  await until(() => !c.queue.stats().size, 'commit');
  assert.equal(c.queue.stats().bytes, 0);
  await client.write(trace);
  await until(() => c.queue.stats().delivered === 2, 'gRPC batch');
  await c.close();
  const bytes = encodeBatch(log(), 'protobuf').length;
  const b = await start(
    () => {
      throw new DeliveryError('paused', true, 60000);
    },
    { capacity: 5, maxBytes: bytes },
  );
  await put(b);
  assert.equal(b.queue.stats().bytes, bytes);
  await assert.rejects(put(b), (e) => e.retryable);
  await assert.rejects(put(b, log('larger')), (e) => !e.retryable && /413/.test(e.message));
  assert.equal(b.queue.stats().size, 1);
});

test('ready batches yield between deliveries without waiting for a timer', async (t) => {
  const { openQueue } = await import('../dist/queue.js');
  const { path } = await fixture(t);
  const seen = [];
  const queue = openQueue({ path, destination: 'orders' }, (batch) => {
    seen.push(body(batch));
  });
  try {
    queue.write(log('one'));
    queue.write(log('two'));
    queue.write(log('three'));
    // Freeze timeouts so this checks scheduling without a wall-clock threshold.
    t.mock.timers.enable({ apis: ['setTimeout'] });
    queue.start();
    await nextTurn();
    assert.deepEqual(seen, ['one']);
    await nextTurn();
    assert.deepEqual(seen, ['one', 'two']);
    await queue.stop();
    await nextTurn();
    assert.equal(queue.stats().size, 1);
    assert.deepEqual(seen, ['one', 'two']);
  } finally {
    await queue.stop();
    queue.close();
  }
});

test('transient failures preserve per-signal ordering while other signals make progress', async (t) => {
  const { start } = await fixture(t);
  const sent = [];
  let resume = false;
  let attempts = 0;
  const c = await start((batch) => {
    if (batch.signal === 'logs') {
      if (!resume) {
        attempts++;
        assert.equal(body(batch), 'one');
        throw new DeliveryError('busy', true, 100);
      }
      sent.push(body(batch));
    } else sent.push(batch.signal);
  });
  await put(c);
  await put(c, log('two'));
  await put(c, points);
  await put(c, trace);
  await until(() => sent.length === 2 && attempts > 0, 'independent delivery');
  assert.deepEqual([...sent].sort(), ['metrics', 'traces']);
  assert.equal(c.queue.stats().size, 2);
  resume = true;
  await until(() => !c.queue.stats().size, 'retry');
  assert.deepEqual(sent.slice(2), ['one', 'two']);
  assert.equal(c.queue.stats().delivered, 7);
  assert.equal(c.queue.stats().retries, attempts);
});

test('permanent failures survive reopen and require explicit recovery, partial success is terminal', async (t) => {
  const { start } = await fixture(t);
  const results = [];
  const first = await start(
    (batch) => {
      if (batch.signal === 'metrics') return { rejected: 2, message: 'two invalid points' };
      throw new DeliveryError('unauthorized', false);
    },
    { onPartialSuccess: (signal, result) => results.push([signal, result]) },
  );
  await put(first);
  await put(first, points);
  await until(
    () => first.queue.stats().failed === 1 && results.length,
    'quarantine and partial success',
  );
  assert.deepEqual(results, [['metrics', { rejected: 2, message: 'two invalid points' }]]);
  assert.equal(first.queue.stats().rejected, 2);
  assert.equal(first.queue.stats().delivered, 2);
  await first.close();
  await assert.rejects(
    start(() => {}, { destination: 'another' }),
    /different destination/,
  );
  const received = [];
  const next = await start((batch) => {
    received.push(body(batch));
  });
  assert.equal(next.queue.stats().failed, 1);
  await put(next, log('two'));
  await until(() => received.length, 'newer batches');
  assert.deepEqual(received, ['two']);
  assert.equal(next.queue.retryFailed(), 1);
  await until(() => next.queue.stats().size === 0, 'permanent retry');
  assert.deepEqual(received, ['two', 'one']);
  assert.equal(next.queue.retryFailed(), 0);
  await next.close();
  const final = await start(
    () => {
      throw Error('unexpected replay');
    },
    { destination: 'another' },
  );
  assert.equal(final.queue.stats().size, 0);
});

test('an unfinished delivery remains on disk after bounded shutdown and late completion', async (t) => {
  const { start } = await fixture(t);
  const gate = Promise.withResolvers();
  let active = false;
  const c = await start(
    async () => {
      active = true;
      await gate.promise;
    },
    {},
    { shutdownTimeoutMs: 30 },
  );
  await put(c);
  await until(() => active, 'blocked export');
  await c.close();
  const seen = [];
  const reopened = await start((batch) => {
    seen.push(body(batch));
  });
  gate.resolve();
  await until(() => reopened.queue.stats().delivered === 1, 'restart');
  assert.deepEqual(seen, ['one']);
  assert.equal(reopened.queue.stats().size, 0);
});

test('validates queue ownership, releases locks on failed startup, and keeps direct delivery as default', async (t) => {
  const { start, path } = await fixture(t);
  await assert.rejects(startCollector({ port: 0, queue: { path, destination: 'orders' } }), /sink/);
  await assert.rejects(
    start(() => {}, { capacity: 0 }),
    /capacity/,
  );
  await assert.rejects(
    start(() => {}, { path: ':memory:' }),
    /queue file/,
  );
  const c = await start(() => {});
  await assert.rejects(
    start(() => {}),
    /locked|busy/i,
  );
  await c.close();
  const other = await startCollector({ port: 0 });
  t.after(() => other.close());
  assert.equal(other.queue, undefined);
  await assert.rejects(
    start(() => {}, {}, { port: other.port }),
    { code: 'EADDRINUSE' },
  );
  const reopened = await start(() => {});
  assert.equal(reopened.queue.stats().size, 0);
});

test(
  'CLI replays all signals after SIGKILL between local acknowledgement and upstream response',
  { timeout: 30000 },
  async (t) => {
    const { path } = await fixture(t);
    let online = false;
    const seen = [];
    const waiting = [];
    const upstream = createServer(async (req, res) => {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const batch = decodeBatch(req.url.slice(4), Buffer.concat(chunks), 'protobuf');
      if (!online) {
        waiting.push(batch.signal);
        return;
      }
      seen.push(batch);
      res.writeHead(200, { 'content-type': 'application/x-protobuf' }).end();
    });
    upstream.listen(0, '127.0.0.1');
    await once(upstream, 'listening');
    t.after(() => {
      upstream.closeAllConnections();
      upstream.close();
    });
    const launch = async () => {
      const proc = spawn(
        process.execPath,
        [
          'dist/cli.js',
          'serve',
          '--forward',
          'http://127.0.0.1:' + upstream.address().port,
          '--port',
          '0',
          '--no-grpc',
          '--queue',
          path,
          '--redact',
          'api-key',
        ],
        {
          env: Object.fromEntries(
            Object.entries(process.env).filter(([key]) => !key.startsWith('OTEL_')),
          ),
        },
      );
      const exited = once(proc, 'exit');
      t.after(async () => {
        if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGKILL');
        await exited;
      });
      const lines = createInterface({ input: proc.stderr });
      let output = '';
      for await (const line of lines) {
        output += line + '\n';
        if (line.startsWith('OTLP/HTTP ')) return { url: line.split(' ')[1], proc, exited };
      }
      assert.fail(output);
    };
    const first = await launch();
    await Promise.all([put(first, log()), put(first, points), put(first, trace)]);
    await until(() => waiting.length === 3, 'three unacknowledged upstream calls');
    first.proc.kill('SIGKILL');
    assert.equal((await first.exited)[1], 'SIGKILL');
    online = true;
    const next = await launch();
    await until(
      async () =>
        /otelcol_exporter_queue_size 0\n/.test(await (await fetch(next.url + '/metrics')).text()),
      'WAL recovery',
    );
    assert.deepEqual(seen.map((b) => b.signal).sort(), ['logs', 'metrics', 'traces']);
    const record = batchJson(seen.find((b) => b.signal === 'logs')).resourceLogs[0].scopeLogs[0]
      .logRecords[0];
    assert.equal(record.timeUnixNano, '18446744073709551615');
    assert.equal(record.attributes[0].value.stringValue, '[REDACTED]');
    next.proc.kill('SIGTERM');
    assert.equal((await next.exited)[0], 0);
  },
);

test('startup recovery retries held batches only when requested and respects stored retry times', async (t) => {
  const { start } = await fixture(t);
  const c = await start((batch) => {
    if (batch.signal === 'logs') throw new DeliveryError('retry later', true, 350);
    throw new DeliveryError('permanent', false);
  });
  await put(c, trace);
  const earliest = Date.now() + 350;
  await put(c);
  // A busy event loop can miss the first retry before this poll runs.
  await until(() => c.queue.stats().failed === 1 && c.queue.stats().retries >= 1, 'failure states');
  await c.close();
  const seen = [];
  const d = await start(
    (batch) => {
      seen.push([batch.signal, Date.now()]);
    },
    { retryFailed: true },
  );
  await until(() => d.queue.stats().size === 0, 'all retried');
  assert.equal(seen.length, 2);
  assert.ok(seen.find(([signal]) => signal === 'logs')[1] >= earliest);
  assert.equal(d.queue.stats().failed, 0);
});

test('a damaged payload is held while the next batch proceeds', async (t) => {
  const { start, path } = await fixture(t);
  const c = await start(() => {
    throw new DeliveryError('hold', false);
  });
  await put(c);
  await until(() => c.queue.stats().failed === 1, 'held data');
  await c.close();
  const { DatabaseSync } = await import('node:sqlite');
  const db = new DatabaseSync(path);
  try {
    db.exec("UPDATE batches SET payload=x'ff'");
  } finally {
    db.close();
  }
  const seen = [],
    errors = [];
  const d = await start(
    (batch) => {
      seen.push(body(batch));
    },
    { retryFailed: true },
    { onError: (e) => errors.push(e.message) },
  );
  await put(d, log('two'));
  await until(() => seen.length === 1, 'later valid batch');
  assert.equal(d.queue.stats().failed, 1);
  assert.deepEqual(seen, ['two']);
  assert.deepEqual(errors, ['Invalid stored logs batch']);
});

test('readiness follows queued delivery through a retry and recovery', async t => {
  const { start } = await fixture(t);
  let offline = true;
  const c = await start(async () => {
    if (offline) throw new Error('offline');
  }, { capacity: 2 }, { readinessFailureThreshold: 1 });
  await put(c);
  const read = async () => (await fetch(c.url + '/readyz')).json();
  await until(async () => !(await read()).ready, 'failed forwarding');
  const status = await read();
  assert.ok(status.consecutiveFailures >= 1);
  assert.equal(status.lastSuccessfulExport, null);
  assert.equal(status.queueUtilization, 0.5);
  offline = false;
  await until(async () => (await read()).ready, 'readiness recovery');
  assert.equal((await read()).queueUtilization, 0);
});
