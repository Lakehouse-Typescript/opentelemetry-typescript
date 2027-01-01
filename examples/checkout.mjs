// Run `npm run demo` from the repository root.

import {
  createTelemetry,
  startCollector,
  SeverityNumber,
  batchJson,
} from 'opentelemetry-typescript';

const collector = await startCollector({ port: 0, redactKeys: ['customer.email'] });
try {
  const sdk = createTelemetry({ serviceName: 'orders', endpoint: collector.url, processorMetrics: true, env: {} });
  const orders = sdk.meter.createCounter('orders.completed');
  try {
    await sdk.withSpan('checkout', async (span) => {
      span.setAttribute('order.items', 2);
      await sdk.withSpan('reserve', () =>
        sdk.logger.emit({
          body: 'Reserved inventory',
          severityNumber: SeverityNumber.INFO,
          attributes: { 'customer.email': 'sample@example.org' },
        }),
      );
      orders.add(1, { region: 'west' });
    });
    // Let the final metric collection include the completed span and log exports.
    await sdk.forceFlush();
  } finally {
    await sdk.shutdown();
  }
  console.table(collector.stats());
  for (const batch of collector.batches) console.log(JSON.stringify(batchJson(batch), null, 2));
} finally {
  await collector.close();
}
