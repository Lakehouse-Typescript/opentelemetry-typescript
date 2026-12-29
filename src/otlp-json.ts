// OTLP carries IEEE 754 doubles. JSON.stringify normally turns the number -0 into 0.
const negativeZero = (JSON as JSON & { rawJSON(text: string): object }).rawJSON('-0');

export function stringifyOtlp(data: unknown) {
  return JSON.stringify(data, (_, value) => (Object.is(value, -0) ? negativeZero : value));
}
