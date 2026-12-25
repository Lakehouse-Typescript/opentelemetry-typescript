import { startCollector, httpSink } from 'opentelemetry-typescript';

const endpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
if (!endpoint) throw new Error('Set OTEL_EXPORTER_OTLP_ENDPOINT to the upstream HTTP base URL');
const collector = await startCollector({
  port: 4318,
  grpcPort: 4317,
  minimumSeverity: 9,
  redactKeys: ['authorization', 'cookie', 'customer.email'],
  resourceAttributes: { 'deployment.environment.name': 'staging' },
  sink: httpSink({ endpoint, gzip: true }),
  onError: (error) => console.error('Upstream delivery failed', error.message),
});
console.error('Listening on', collector.url, collector.grpcAddress);
const close = () => {
  void collector.close();
};
process.once('SIGINT', close);
process.once('SIGTERM', close);
