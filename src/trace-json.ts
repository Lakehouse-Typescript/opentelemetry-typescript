import { JsonTraceSerializer } from '@opentelemetry/otlp-transformer';
import type { ReadableSpan } from '@opentelemetry/sdk-trace';

// The SDK emits each numeric AnyValue as a one-field object. Its JSON writer
// uses numbers for int64 and switches to double outside the safe range. Match
// the protobuf writer and preserve the decimal int64 strings expected by OTLP.
// Keys inside string attributes have escaped quotes and cannot match here.
const integerValue = /\{"(int|double)Value":(-?\d+)\}/g;
function decimal(value: string, kind: string, digits: string) {
  if (kind === 'int') return '{"intValue":"' + digits + '"}';
  const n = Number(digits);
  if (n < -(2 ** 63) || n >= 2 ** 63) return value;
  return '{"intValue":"' + BigInt(n) + '"}';
}

export const jsonTraceSerializer = {
  serializeRequest(spans: ReadableSpan[]) {
    const bytes = JsonTraceSerializer.serializeRequest(spans);
    if (!bytes) return;
    const data = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    if (!data.includes('"intValue":') && !data.includes('"doubleValue":')) return data;
    return Buffer.from(data.toString().replace(integerValue, decimal));
  },
};
