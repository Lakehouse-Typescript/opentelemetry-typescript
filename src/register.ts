import { instrumentNode } from './instrumentation.js';

export const telemetry = instrumentNode({
  onError: (signal, error) => console.error('OpenTelemetry', signal, error.message),
  onPartialSuccess: (signal, result) =>
    console.warn('OpenTelemetry', signal, result.rejected, 'rejected', result.message),
});
process.once('beforeExit', () => {
  void telemetry
    .shutdown()
    .catch((error) => console.error('OpenTelemetry shutdown failed', error.message));
});
