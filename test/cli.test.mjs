import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execFile } from 'node:child_process';
import { once } from 'node:events';
import { promisify } from 'node:util';
import { mkdtemp, readFile, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'node:http';
import { get } from 'node:https';
import { credentials } from '@grpc/grpc-js';
import { startCollector, decodeBatch, grpcSink } from 'opentelemetry-typescript';

const run = promisify(execFile);
const env = Object.fromEntries(
  Object.entries(process.env).filter(([key]) => !key.startsWith('OTEL_')),
);
const cli = (...args) => run(process.execPath, ['dist/cli.js', ...args], { env, timeout: 30000 });
async function temp(t) {
  const dir = await mkdtemp(join(tmpdir(), 'otel-ts-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test(
  'CLI serves both listeners, appends private NDJSON and replays through gRPC',
  { timeout: 60000 },
  async (t) => {
    const path = join(await temp(t), 'capture.ndjson');
    const server = spawn(
      process.execPath,
      [
        'dist/cli.js',
        'serve',
        '--port',
        '0',
        '--grpc-port',
        '0',
        '--file',
        path,
        '--resource',
        'region=west',
      ],
      { env },
    );
    const exit = once(server, 'exit');
    t.after(() => {
      if (server.exitCode === null) server.kill('SIGKILL');
    });
    const [data] = await once(server.stderr, 'data');
    const match = /OTLP\/HTTP (\S+)\s+OTLP\/gRPC (\S+)/.exec(data.toString());
    assert.ok(match, data.toString());
    await cli('demo', '--endpoint', match[1], '--protocol', 'http/json', '--gzip');
    const contents = await readFile(path, 'utf8');
    assert.equal((await stat(path)).mode & 0o077, 0);
    const batches = contents
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line));
    assert.deepEqual(batches.map((b) => b.signal).sort(), ['logs', 'metrics', 'traces']);
    assert.match(contents, /west/);
    const collector = await startCollector({ port: 0, grpcPort: 0 });
    t.after(() => collector.close());
    await cli(
      'replay',
      path,
      '--endpoint',
      'http://' + collector.grpcAddress,
      '--protocol',
      'grpc',
    );
    assert.deepEqual(collector.batches.map((b) => b.signal).sort(), ['logs', 'metrics', 'traces']);
    server.kill('SIGTERM');
    assert.deepEqual(await exit, [0, null]);
  },
);

test('CLI rejects incompatible options before opening listeners', async () => {
  assert.match((await cli('--help')).stdout, /OTLP/);
  for (const args of [
    ['--port', '65536'],
    ['--no-grpc', '--grpc-port', '0'],
    ['--file', 'x', '--forward', 'http://localhost'],
    ['--cert', 'missing'],
    ['--queue', 'missing-destination.sqlite'],
    ['--queue-capacity', '1'],
    ['--retry-failed'],
    ['--port', '4318', '--forward', 'http://127.0.0.1:4318'],
    ['--grpc-port', '4317', '--protocol', 'grpc', '--forward', 'http://localhost:4317'],
    ['replay'],
    ['demo', '--port', '1234'],
  ]) {
    await assert.rejects(cli(...args), (e) => e.code === 1 && !!e.stderr);
  }
});

test('preload exports a real fetch at process exit', async (t) => {
  const c = await startCollector({ port: 0 });
  t.after(() => c.close());
  const server = createServer((req, res) => res.end('ok'));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const url = 'http://127.0.0.1:' + server.address().port;
  const { stderr } = await run(
    process.execPath,
    [
      '--import',
      'opentelemetry-typescript/register',
      '--input-type=module',
      '-e',
      'await (await fetch(' + JSON.stringify(url) + ')).text()',
    ],
    { env: { ...env, OTEL_EXPORTER_OTLP_ENDPOINT: c.url }, timeout: 30000 },
  );
  assert.equal(stderr, '');
  assert.equal(c.stats().traces.accepted, 1);
  assert.ok(c.stats().metrics.accepted > 0);
});

test('local mutual TLS authenticates HTTP and gRPC clients', { timeout: 30000 }, async (t) => {
  const dir = await temp(t);
  const keyPath = join(dir, 'key.pem'),
    certPath = join(dir, 'cert.pem');
  try {
    await run('openssl', [
      'req',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-days',
      '1',
      '-subj',
      '/CN=localhost',
      '-addext',
      'subjectAltName=DNS:localhost,IP:127.0.0.1',
      '-keyout',
      keyPath,
      '-out',
      certPath,
    ]);
  } catch (error) {
    if (error.code === 'ENOENT') return t.skip('OpenSSL enables the ephemeral certificate fixture');
    throw error;
  }
  const key = await readFile(keyPath),
    cert = await readFile(certPath);
  const c = await startCollector({
    host: '127.0.0.1',
    port: 0,
    grpcPort: 0,
    tls: { cert, key, clientCa: cert },
  });
  t.after(() => c.close());
  const health = (opts) =>
    new Promise((resolve, reject) => {
      get(c.url + '/healthz', { ca: cert, agent: false, ...opts }, (res) => {
        res.resume();
        resolve(res.statusCode);
      }).on('error', reject);
    });
  await assert.rejects(health({}));
  assert.equal(await health({ cert, key }), 200);
  const client = grpcSink({
    address: c.grpcAddress.replace('127.0.0.1', 'localhost'),
    credentials: credentials.createSsl(cert, key, cert),
    maxAttempts: 1,
  });
  t.after(() => client.close());
  const batch = decodeBatch('logs', await readFile('test/fixtures/logs.json'), 'json');
  assert.equal((await client.write(batch)).rejected, 0);
  assert.ok(c.stats().logs.accepted > 0);
});

test('capture replay preserves unquoted 64-bit values and locates mismatched signal envelopes', async (t) => {
  const { decodeJsonLine, jsonLine } = await import('opentelemetry-typescript');
  const path = join(await temp(t), 'records.ndjson');
  const { writeFile } = await import('node:fs/promises');
  const c = await startCollector({ port: 0 });
  t.after(() => c.close());
  const raw =
    '{"signal":"logs","data":{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":18446744073709551615,"body":{"intValue":-9223372036854775808}}]}]}]}}';
  const decoded = decodeJsonLine(raw);
  assert.deepEqual(decodeJsonLine(jsonLine(decoded)), decoded);
  await writeFile(path, raw + '\n\n{"signal":"metrics","data":{"resourceLogs":[]}}\n');
  await assert.rejects(
    cli('replay', path, '--endpoint', c.url),
    (e) => e.code === 1 && /line 3/.test(e.stderr),
  );
  assert.equal(c.stats().metrics.requests, 0);
  const record = c.batches[0].request.resourceLogs[0].scopeLogs[0].logRecords[0];
  assert.equal(record.timeUnixNano, 18446744073709551615n);
  assert.equal(record.body.value.value, -9223372036854775808n);
});
