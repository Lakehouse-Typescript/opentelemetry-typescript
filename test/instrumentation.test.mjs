import test from 'node:test';
import assert from 'node:assert/strict';
import { instrumentNode } from 'opentelemetry-typescript/instrumentation';
import { memorySink, batchJson } from 'opentelemetry-typescript';

test('Node fetch propagates one trace to an HTTP server and records duration', async (t) => {
  const sink = memorySink();
  const sdk = instrumentNode({ sink: sink.write, serviceName: 'svc', env: {} });
  t.after(() => sdk.shutdown());
  const { createServer } = await import('node:http');
  const server = createServer((req, res) => res.end(req.headers.traceparent ?? 'missing'));
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  await sdk.withSpan('load', async (span) => {
    const response = await fetch('http://127.0.0.1:' + server.address().port);
    assert.equal((await response.text()).split('-')[1], span.spanContext().traceId);
  });
  await sdk.shutdown();
  const spans = sink.batches
    .filter((b) => b.signal === 'traces')
    .flatMap((b) =>
      batchJson(b).resourceSpans.flatMap((g) => g.scopeSpans.flatMap((s) => s.spans)),
    );
  const client = spans.find((s) => s.kind === 3);
  const incoming = spans.find((s) => s.kind === 2);
  assert.equal(spans.length, 3);
  assert.equal(new Set(spans.map((s) => s.traceId)).size, 1);
  assert.equal(incoming.parentSpanId, client.spanId);
  assert.equal(client.parentSpanId, spans.find((s) => s.name === 'load').spanId);
  assert.match(JSON.stringify(sink.batches.map(batchJson)), /http.client.request.duration/);
});
