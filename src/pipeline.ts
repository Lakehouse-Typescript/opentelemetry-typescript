import { create } from '@bufbuild/protobuf';
import {
  common,
  decodeBatch,
  encodeBatch,
  resource,
  metrics,
  type Batch,
  type Encoding,
  type ExportResult,
  type Signal,
} from './protocol.js';

export type Sink = (batch: Batch) => void | ExportResult | Promise<void | ExportResult>;

// Collector batches can be edited by processors. Only SDK exports arrive already serialized.
export function createExporter(
  encoding: Encoding,
  send: (signal: Signal, bytes: Buffer, abort?: AbortSignal) => Promise<ExportResult>,
) {
  return {
    encoding,
    async write(batch: Batch) {
      return send(batch.signal, encodeBatch(batch, encoding));
    },
    async writeSerialized(
      signal: Signal,
      bytes: Uint8Array,
      abort?: AbortSignal,
      source: Encoding = 'protobuf',
    ) {
      abort?.throwIfAborted();
      const body =
        encoding === source
          ? Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
          : encodeBatch(decodeBatch(signal, bytes, source), encoding);
      return send(signal, body, abort);
    },
  };
}

export class PayloadTooLarge extends Error {}
export type Processor = (batch: Batch) => void | Promise<void>;
export interface ProcessingOptions {
  /** Replace matching attribute and structured log keys, including nested lists. */
  redactKeys?: readonly string[];
  resourceAttributes?: Readonly<Record<string, string>>;
  minimumSeverity?: number;
  processors?: readonly Processor[];
}

export function integer(name: string, value: number, min = 1, max = 2147483647): number {
  if (!Number.isSafeInteger(value) || value < min || value > max)
    throw new RangeError(name + ' must be an integer between ' + min + ' and ' + max);
  return value;
}

function validId(id: Uint8Array, length: number) {
  return id.length === length && id.some((byte) => byte !== 0);
}

type Point =
  | metrics.NumberDataPoint
  | metrics.HistogramDataPoint
  | metrics.ExponentialHistogramDataPoint
  | metrics.SummaryDataPoint;

function sum(counts: readonly bigint[] = []) {
  return counts.reduce((total, value) => total + value, 0n);
}

function validPoint(point: Point, gauge: boolean) {
  // Gauges represent a single observation, independent of any aggregation interval.
  if (point.timeUnixNano === 0n || (!gauge && point.startTimeUnixNano > point.timeUnixNano))
    return false;
  // OTLP's no-recorded-value flag explicitly marks a gap in a series.
  if (point.flags & 1) return true;
  if ('value' in point) return point.value.case !== undefined;
  if (point.count === 0n && point.sum !== undefined && point.sum !== 0) return false;
  if ('quantileValues' in point) {
    return point.quantileValues.every(
      ({ quantile, value }, i, all) =>
        quantile >= 0 &&
        quantile <= 1 &&
        value >= 0 &&
        (i === 0 || quantile > all[i - 1]!.quantile),
    );
  }
  if ('zeroCount' in point) {
    return (
      point.zeroCount + sum(point.positive?.bucketCounts) + sum(point.negative?.bucketCounts) ===
      point.count
    );
  }
  const { explicitBounds, bucketCounts } = point;
  if (!bucketCounts.length) return !explicitBounds.length;
  return (
    bucketCounts.length === explicitBounds.length + 1 &&
    sum(bucketCounts) === point.count &&
    explicitBounds.every(
      (bound, index) => !Number.isNaN(bound) && (index === 0 || bound > explicitBounds[index - 1]!),
    )
  );
}

function redact(value: unknown, keys: Set<string>) {
  if (!value || typeof value !== 'object' || value instanceof Uint8Array) return;
  if ('$typeName' in value && value.$typeName === common.KeyValueSchema.typeName) {
    const pair = value as common.KeyValue;
    if (keys.has(pair.key.toLowerCase())) {
      pair.value = create(common.AnyValueSchema, {
        value: { case: 'stringValue', value: '[REDACTED]' },
      });
      return;
    }
  }
  for (const child of Object.values(value)) redact(child, keys);
}

export function countItems(batch: Batch): number {
  let count = 0;
  switch (batch.signal) {
    case 'traces':
      for (const group of batch.request.resourceSpans)
        for (const scope of group.scopeSpans) count += scope.spans.length;
      break;
    case 'logs':
      for (const group of batch.request.resourceLogs)
        for (const scope of group.scopeLogs) count += scope.logRecords.length;
      break;
    case 'metrics':
      for (const group of batch.request.resourceMetrics)
        for (const scope of group.scopeMetrics)
          for (const metric of scope.metrics) count += metric.data.value?.dataPoints.length ?? 0;
  }
  return count;
}

export class InvalidRejectionCount extends RangeError {}

export function validRejectionCount(rejected: number, sent: number) {
  return Number.isSafeInteger(rejected) && rejected >= 0 && rejected <= sent;
}

export function createPipeline(options: ProcessingOptions, sink: Sink) {
  const keys = new Set(options.redactKeys?.map((key) => key.toLowerCase()));
  const attributes = Object.entries(options.resourceAttributes ?? {});
  const minimum = integer('minimumSeverity', options.minimumSeverity ?? 0, 0, 24);
  return async (batch: Batch) => {
    const received = countItems(batch);
    let filtered = 0;
    let rejected = 0;
    if (batch.signal === 'traces') {
      for (const group of batch.request.resourceSpans)
        for (const scope of group.scopeSpans) {
          scope.spans = scope.spans.filter((span) => {
            const valid =
              validId(span.traceId, 16) &&
              validId(span.spanId, 8) &&
              (!span.parentSpanId.length || validId(span.parentSpanId, 8)) &&
              span.name.length > 0 &&
              span.endTimeUnixNano >= span.startTimeUnixNano;
            if (!valid) rejected++;
            return valid;
          });
        }
    } else if (batch.signal === 'logs') {
      for (const group of batch.request.resourceLogs)
        for (const scope of group.scopeLogs) {
          scope.logRecords = scope.logRecords.filter((log) => {
            if (log.traceId.length && !validId(log.traceId, 16)) log.traceId = new Uint8Array();
            if (log.spanId.length && !validId(log.spanId, 8)) log.spanId = new Uint8Array();
            if (log.severityNumber && log.severityNumber < minimum) {
              filtered++;
              return false;
            }
            return true;
          });
        }
    } else {
      for (const group of batch.request.resourceMetrics)
        for (const scope of group.scopeMetrics) {
          scope.metrics = scope.metrics.filter((metric) => {
            const data = metric.data.value;
            if (!data) return false;
            const points: Point[] = data.dataPoints;
            if (
              !metric.name ||
              ('aggregationTemporality' in data &&
                data.aggregationTemporality !== metrics.AggregationTemporality.DELTA &&
                data.aggregationTemporality !== metrics.AggregationTemporality.CUMULATIVE)
            ) {
              rejected += points.length;
              return false;
            }
            let kept = 0;
            for (const point of points) {
              if (!validPoint(point, metric.data.case === 'gauge')) {
                rejected++;
                continue;
              }
              if ('exemplars' in point && point.exemplars.length)
                point.exemplars = point.exemplars.filter(
                  (sample) => sample.value.case !== undefined,
                );
              points[kept++] = point;
            }
            points.length = kept;
            return kept > 0;
          });
        }
    }

    const groups =
      batch.signal === 'traces'
        ? batch.request.resourceSpans
        : batch.signal === 'logs'
          ? batch.request.resourceLogs
          : batch.request.resourceMetrics;
    if (attributes.length)
      for (const group of groups) {
        const target = (group.resource ??= create(resource.ResourceSchema));
        for (const [key, value] of attributes) {
          target.attributes = target.attributes.filter((pair) => pair.key !== key);
          target.attributes.push(
            create(common.KeyValueSchema, {
              key,
              value: { value: { case: 'stringValue', value } },
            }),
          );
        }
      }
    for (const process of options.processors ?? []) await process(batch);
    if (keys.size) redact(batch.request, keys);
    const sent = countItems(batch);
    const forwarded = Math.min(sent, received - filtered - rejected);
    filtered = received - rejected - forwarded;
    const downstream = sent ? await sink(batch) : undefined;
    const downstreamRejected = downstream?.rejected ?? 0;
    // Acknowledged batches may contain accepted items, so retrying risks duplicates.
    if (!validRejectionCount(downstreamRejected, sent))
      throw new InvalidRejectionCount('Invalid downstream rejection count');
    const message = [
      rejected ? 'Invalid ' + batch.signal + ' records were rejected' : '',
      downstream?.message,
    ]
      .filter(Boolean)
      .join('. ');
    // A processor can add records. Attribute rejections conservatively within the input count.
    const refused = Math.min(downstreamRejected, forwarded);
    return {
      received,
      filtered,
      accepted: forwarded - refused,
      rejected: rejected + refused,
      message,
    };
  };
}

export function newStats() {
  return { requests: 0, accepted: 0, rejected: 0, filtered: 0, failures: 0 };
}
export type CollectorStats = Record<Signal, ReturnType<typeof newStats>>;
