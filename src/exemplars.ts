import { create } from '@bufbuild/protobuf';
import {
  context,
  isSpanContextValid,
  trace,
  TraceFlags,
  ValueType,
  type Histogram as Instrument,
  type HrTime,
} from '@opentelemetry/api';
import { hrTime, type InstrumentationScope } from '@opentelemetry/core';
import { ProtobufMetricsSerializer } from '@opentelemetry/otlp-transformer';
import type { Resource } from '@opentelemetry/resources';
import {
  AggregationTemporality,
  DataPointType,
  type CollectionResult,
  type DataPoint,
  type Histogram,
  type HistogramMetricData,
  type ResourceMetrics,
  type ScopeMetrics,
} from '@opentelemetry/sdk-metrics';
import { type Batch, decodeBatch, encodeBatch, metrics } from './protocol.js';

export interface ExemplarHistogramOptions {
  /** Unit of both recorded values and boundaries, for example "s" for seconds. */
  unit: string;
  /** Inclusive upper bounds. The final bucket includes all larger measurements. */
  boundaries: readonly number[];
  description?: string;
}

export type ExemplarAttributes = Readonly<Record<string, string | number | boolean>>;
export type ExemplarHistogram = Instrument<ExemplarAttributes>;

interface Sample {
  value: number;
  time: HrTime;
  traceId: string;
  spanId: string;
}

interface Series {
  attributes: ExemplarAttributes;
  value: Histogram & { sum: number };
  samples: Map<number, Sample>;
}

const overflow = { 'otel.metric.overflow': true };
const empty: ExemplarAttributes = {};

function labels(attributes: ExemplarAttributes): ExemplarAttributes {
  if (attributes === empty) return empty;
  if (
    !attributes ||
    typeof attributes !== 'object' ||
    (Object.getPrototypeOf(attributes) !== Object.prototype &&
      Object.getPrototypeOf(attributes) !== null)
  )
    throw new TypeError('Expected histogram attributes as a record');
  const result: Record<string, string | number | boolean> = Object.create(null);
  for (const key of Object.keys(attributes).sort()) {
    const value = attributes[key];
    if (!key || key === 'otel.metric.overflow')
      throw new TypeError('Invalid histogram attribute name: ' + key);
    if (typeof value !== 'string' && typeof value !== 'boolean' && !Number.isFinite(value))
      throw new TypeError('Expected a string, boolean or finite number for ' + key);
    result[key] = value!;
  }
  return result;
}

function bucketOf(value: number, bounds: number[]) {
  let lo = 0;
  let hi = bounds.length;
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    if (value <= bounds[mid]!) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}

function exemplar({ value, time, traceId, spanId }: Sample) {
  return create(metrics.ExemplarSchema, {
    value: { case: 'asDouble', value },
    timeUnixNano: BigInt(time[0]) * 1_000_000_000n + BigInt(time[1]),
    traceId: Buffer.from(traceId, 'hex'),
    spanId: Buffer.from(spanId, 'hex'),
  });
}

interface State {
  descriptor: HistogramMetricData['descriptor'];
  boundaries: number[];
  series: Map<string, Series>;
  start: HrTime;
  instrument: ExemplarHistogram;
}

/** A source for the SDK's periodic reader. Each collection takes its own immutable snapshot. */
export function exemplarHistograms(
  resource: Resource,
  scope: InstrumentationScope,
  limit: number,
  temporality: AggregationTemporality,
) {
  const histograms = new Map<string, State>();
  // The SDK splits a collection by copying groups and slicing arrays, retaining each point.
  const snapshots = new WeakMap<DataPoint<Histogram>, Sample[]>();
  let enabled = limit > 0;

  function createExemplarHistogram(
    name: string,
    options: ExemplarHistogramOptions,
  ): ExemplarHistogram {
    if (typeof name !== 'string' || !/^[a-z][a-z0-9_.\-/]{0,254}$/i.test(name))
      throw new TypeError('Expected a valid OpenTelemetry histogram name');
    if (typeof options?.unit !== 'string' || !/^[!-~]{1,63}$/.test(options.unit))
      throw new TypeError('Expected a histogram unit of 1 to 63 printable ASCII characters');
    const { unit, description = '' } = options;
    if (typeof description !== 'string') throw new TypeError('Expected a histogram description');
    if (!Array.isArray(options.boundaries)) throw new TypeError('Expected histogram boundaries');
    const boundaries: number[] = [...options.boundaries];
    if (boundaries.some((b, i) => !Number.isFinite(b) || (i > 0 && b <= boundaries[i - 1]!)))
      throw new RangeError('Histogram boundaries must be finite and strictly increasing');
    if (!enabled) return { record() {} };

    const key = name.toLowerCase();
    const previous = histograms.get(key);
    if (previous) {
      if (
        unit !== previous.descriptor.unit ||
        description !== previous.descriptor.description ||
        boundaries.length !== previous.boundaries.length ||
        boundaries.some((v, i) => v !== previous.boundaries[i])
      )
        throw new Error('Conflicting exemplar histogram definition for ' + name);
      return previous.instrument;
    }

    const series = new Map<string, Series>();
    const instrument: ExemplarHistogram = {
      record(value, attributes = empty, parent = context.active()) {
        if (!enabled) return;
        if (!Number.isFinite(value) || value < 0)
          throw new RangeError('Expected a finite nonnegative histogram measurement');
        const span = trace.getSpanContext(parent);
        let attrs = labels(attributes);
        let id = attrs === empty ? '{}' : JSON.stringify(attrs);
        let point = series.get(id);
        // Like the SDK, reserve one slot per instrument for overflow.
        if (!point && series.size >= limit - 1) {
          id = '';
          attrs = overflow;
          point = series.get(id);
        }
        if (!point) {
          point = {
            attributes: attrs,
            value: {
              count: 0,
              sum: 0,
              buckets: { boundaries, counts: Array(boundaries.length + 1).fill(0) },
            },
            samples: new Map(),
          };
          series.set(id, point);
        }
        const data = point.value;
        const bucket = bucketOf(value, boundaries);
        if (!Number.isFinite(data.sum + value) || data.count >= Number.MAX_SAFE_INTEGER)
          throw new RangeError('Histogram count or sum exceeds the numeric range');
        data.count++;
        data.sum += value;
        data.min = Math.min(data.min ?? value, value);
        data.max = Math.max(data.max ?? value, value);
        data.buckets.counts[bucket]!++;
        // An aligned reservoir keeps the last eligible measurement in each bucket.
        if (span && span.traceFlags & TraceFlags.SAMPLED && isSpanContextValid(span)) {
          point.samples.set(bucket, {
            value,
            time: hrTime(),
            traceId: span.traceId,
            spanId: span.spanId,
          });
        }
      },
    };
    histograms.set(key, {
      descriptor: { name, unit, description, valueType: ValueType.DOUBLE },
      boundaries,
      series,
      start: hrTime(),
      instrument,
    });
    return instrument;
  }

  async function collect(): Promise<CollectionResult> {
    const endTime = hrTime();
    const group: ScopeMetrics = { scope, metrics: [] };
    for (const state of histograms.values()) {
      const { descriptor, series, start } = state;
      if (!series.size) continue;
      const metric: HistogramMetricData = {
        descriptor,
        aggregationTemporality: temporality,
        dataPointType: DataPointType.HISTOGRAM,
        dataPoints: [],
      };
      for (const point of series.values()) {
        const { attributes, value } = point;
        const snapshot: DataPoint<Histogram> = {
          attributes,
          startTime: start,
          endTime,
          value: {
            ...value,
            buckets: { boundaries: state.boundaries, counts: value.buckets.counts.slice() },
          },
        };
        metric.dataPoints.push(snapshot);
        if (point.samples.size) {
          snapshots.set(snapshot, [...point.samples.values()]);
          point.samples.clear();
        }
      }
      if (temporality === AggregationTemporality.DELTA) {
        series.clear();
        state.start = endTime;
      }
      group.metrics.push(metric);
    }
    return {
      resourceMetrics: { resource, scopeMetrics: group.metrics.length ? [group] : [] },
      errors: [],
    };
  }

  // The JS transformer omits exemplars. Only decode batches that contain sampled points.
  function serializeRequest(input: ResourceMetrics) {
    const bytes = ProtobufMetricsSerializer.serializeRequest(input);
    if (!bytes || !histograms.size) {
      return bytes;
    }
    let batch: Batch<'metrics'> | undefined;
    for (const [i, group] of input.scopeMetrics.entries()) {
      for (const [j, metric] of group.metrics.entries()) {
        if (metric.dataPointType !== DataPointType.HISTOGRAM) {
          continue;
        }
        for (const [k, point] of metric.dataPoints.entries()) {
          const samples = snapshots.get(point);
          if (!samples) {
            continue;
          }
          batch ??= decodeBatch('metrics', bytes, 'protobuf');
          const encoded = batch.request.resourceMetrics[0]?.scopeMetrics[i]?.metrics[j];
          const data = encoded?.data;
          const target = data?.case === 'histogram' ? data.value.dataPoints[k] : undefined;
          if (!target || encoded?.name !== metric.descriptor.name) {
            throw new Error('OTLP histogram snapshot does not match the collected points');
          }
          target.exemplars = samples.map(exemplar);
        }
      }
    }
    return batch ? encodeBatch(batch, 'protobuf') : bytes;
  }

  function close() {
    enabled = false;
    for (const state of histograms.values()) state.series.clear();
    histograms.clear();
  }
  return { createExemplarHistogram, collect, serializeRequest, close };
}
