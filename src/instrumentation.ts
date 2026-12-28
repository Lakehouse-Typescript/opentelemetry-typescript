import { createRequire, syncBuiltinESMExports } from 'node:module';
import { registerInstrumentations, type Instrumentation } from '@opentelemetry/instrumentation';
import {
  HttpInstrumentation,
  type HttpInstrumentationConfig,
} from '@opentelemetry/instrumentation-http';
import {
  UndiciInstrumentation,
  type UndiciInstrumentationConfig,
} from '@opentelemetry/instrumentation-undici';
import { createTelemetry, type TelemetryOptions } from './sdk.js';

export interface InstrumentationOptions extends Omit<TelemetryOptions, 'registerGlobals'> {
  http?: HttpInstrumentationConfig | false;
  fetch?: UndiciInstrumentationConfig | false;
  instrumentations?: Instrumentation[];
}

// Node caches the first hook's module exports. Re-enable that hook on subsequent starts.
let http: HttpInstrumentation | undefined;

/** Install before loading the application so libraries see the instrumented modules. */
export function instrumentNode(options: InstrumentationOptions = {}) {
  const sdk = createTelemetry({ ...options, registerGlobals: true });
  const instrumentations: Instrumentation[] = [];
  const disabled = (options.env ?? process.env).OTEL_SDK_DISABLED?.trim().toLowerCase() === 'true';
  const useHttp = !disabled && options.http !== false && options.http?.enabled !== false;
  let unregister: () => void;
  try {
    if (!disabled) {
      if (useHttp) {
        http ??= new HttpInstrumentation({ enabled: false });
        http.setConfig({ ...options.http, enabled: false });
        instrumentations.push(http);
      }
      if (options.fetch !== false && options.fetch?.enabled !== false)
        instrumentations.push(new UndiciInstrumentation(options.fetch));
      instrumentations.push(...(options.instrumentations ?? []));
    }
    unregister = registerInstrumentations({ ...sdk, instrumentations });
    // Load through the CommonJS hooks before refreshing ESM bindings.
    if (useHttp) {
      const load = createRequire(import.meta.url);
      load('node:http');
      load('node:https');
      syncBuiltinESMExports();
    }
  } catch (error) {
    for (const instrumentation of instrumentations) instrumentation.disable();
    if (useHttp) syncBuiltinESMExports();
    void sdk.shutdown().catch(() => {});
    throw error;
  }
  let closing: Promise<void> | undefined;
  function shutdown() {
    return (closing ??= (async () => {
      try {
        unregister();
        syncBuiltinESMExports();
      } finally {
        await sdk.shutdown();
      }
    })());
  }
  return { ...sdk, shutdown, [Symbol.asyncDispose]: shutdown };
}
