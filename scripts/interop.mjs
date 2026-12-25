import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import assert from 'node:assert/strict';
import { batchJson, decodeBatch, encodeBatch } from 'opentelemetry-typescript';

// Go represents the default status and empty bucket range as present messages.
function normalized(batch) {
  const json = batchJson(batch);
  for (const g of json.resourceSpans ?? [])
    for (const s of g.scopeSpans)
      for (const span of s.spans)
        if (span.status && !Object.keys(span.status).length) delete span.status;
  for (const g of json.resourceMetrics ?? [])
    for (const s of g.scopeMetrics)
      for (const metric of s.metrics)
        for (const point of metric.exponentialHistogram?.dataPoints ?? [])
          if (point.negative && !Object.keys(point.negative).length) delete point.negative;
  return json;
}

const dir = mkdtempSync(join(tmpdir(), 'otel-go-'));
const fixtures = Object.entries({
  trace: 'traces',
  metrics: 'metrics',
  logs: 'logs',
  events: 'logs',
});
const representations = [
  ['protobuf', 'pb'],
  ['json', 'json'],
];
const read = (name, signal) =>
  decodeBatch(signal, readFileSync('test/fixtures/' + name + '.json'), 'json');
try {
  for (const [name, signal] of fixtures) {
    const batch = read(name, signal);
    for (const [encoding, suffix] of representations)
      writeFileSync(join(dir, name + '.' + suffix), encodeBatch(batch, encoding));
  }
  execFileSync('go', ['run', '-mod=readonly', '.', dir], { cwd: 'test/go', stdio: 'inherit' });
  for (const [name, signal] of fixtures) {
    const expected = normalized(read(name, signal));
    for (const [encoding, suffix] of representations) {
      const bytes = readFileSync(join(dir, name + '.go.' + suffix));
      assert.deepEqual(normalized(decodeBatch(signal, bytes, encoding)), expected);
    }
  }
  console.log('All eight cross-language round trips passed.');
} finally {
  rmSync(dir, { recursive: true, force: true });
}
