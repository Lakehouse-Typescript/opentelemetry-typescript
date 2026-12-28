import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync, copyFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import assert from 'node:assert/strict';

const cwd = mkdtempSync(join(tmpdir(), 'otel-consumer-'));
try {
  const [pkg] = JSON.parse(
    execFileSync('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', cwd], {
      encoding: 'utf8',
    }),
  );
  const filenames = pkg.files.map((f) => f.path);
  for (const name of [
    'dist/cli.js',
    'dist/index.js',
    'dist/queue.js',
    'dist/index.d.ts',
    'LICENSE',
    'README.md',
    'GUIDE.md',
    'FEATURES.md',
    'THIRD_PARTY_NOTICES.md',
  ])
    assert.ok(filenames.includes(name), name);
  const run = (cmd, args) => execFileSync(cmd, args, { cwd, encoding: 'utf8', timeout: 120000 });
  writeFileSync(
    join(cwd, 'package.json'),
    JSON.stringify({ name: 'otel-consumer', private: true, type: 'module' }),
  );
  run('npm', [
    'install',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
    './' + pkg.filename,
    'typescript@5.9',
    '@types/node@22',
  ]);
  writeFileSync(
    join(cwd, 'main.ts'),
    `
import { createTelemetry, type TelemetryOptions } from 'opentelemetry-typescript/sdk';
import { startCollector, type Sink, type CollectorOptions, type QueueOptions, type QueueStats } from 'opentelemetry-typescript/collector';
import { batchJson, type Batch } from 'opentelemetry-typescript/protocol';
import type { InstrumentationOptions } from 'opentelemetry-typescript/instrumentation';
import type { telemetry } from 'opentelemetry-typescript/register';
import { SeverityNumber } from 'opentelemetry-typescript';
const sink: Sink = (batch: Batch) => {
  if (batch.signal === 'logs') console.log(batch.request.resourceLogs.length, JSON.stringify(batchJson(batch)));
};
const queue:QueueOptions={path:'test.sqlite',destination:'consumer',capacity:10};
const config: CollectorOptions = { port: 0, sink,queue };
const collector=await startCollector(config);
const sdkOptions: TelemetryOptions = {endpoint:collector.url,serviceName:'consumer',env:{}};
const sdk=createTelemetry(sdkOptions);
try {
  const id: number = await sdk.withSpan('example', async span=>{
    span.setAttribute('items',1);
    sdk.logger.emit({body:'packed-consumer',severityNumber:SeverityNumber.INFO});
    return 1;
  });
  sdk.meter.createCounter('requests').add(id);
  await sdk.shutdown();
  const deadline=Date.now()+5000;
  while(collector.queue!.stats().size && Date.now()<deadline) await new Promise(resolve=>setTimeout(resolve,10));
  const stats:QueueStats=collector.queue!.stats();
  if(stats.delivered!==3)throw new Error('Expected three queued items');
} finally {await collector.close();}
`,
  );
  run('node_modules/.bin/tsc', [
    '--strict',
    '--target',
    'es2023',
    '--module',
    'nodenext',
    '--lib',
    'es2023',
    '--types',
    'node',
    'main.ts',
  ]);
  assert.match(run(process.execPath, ['main.js']), /packed-consumer/);
  assert.match(run('node_modules/.bin/opentelemetry-typescript', ['--help']), /serve/);
  copyFileSync('examples/checkout.mjs', join(cwd, 'checkout.mjs'));
  assert.match(run(process.execPath, ['checkout.mjs']), /REDACTED/);
  console.log('Verified ' + pkg.filename + ' (' + pkg.size + ' bytes), types, CLI and example');
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
