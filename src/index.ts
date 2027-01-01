export type { ExportLogsServiceRequest } from './gen/opentelemetry/proto/collector/logs/v1/logs_service_pb.js';
export * from './sdk.js';
export * from './collector.js';
export {
  batchJson,
  createBatch,
  createAttributes,
  decodeBatch,
  decodeJsonLine,
  encodeBatch,
  decodeResponse,
  encodeResponse,
  type Encoding,
  type Batch,
  type AttributeValue,
  type BatchInit,
  type Signal,
  type ExportResult,
  type Requests,
} from './protocol.js';
export { isDeliveryError } from './sinks.js';
export type { KeyValue } from './gen/opentelemetry/proto/common/v1/common_pb.js';
export type { ExportTraceServiceRequest } from './gen/opentelemetry/proto/collector/trace/v1/trace_service_pb.js';
export type {
  ExportMetricsServiceRequest,
} from './gen/opentelemetry/proto/collector/metrics/v1/metrics_service_pb.js';
