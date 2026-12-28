export {
  createIndex,
  dropIndex,
  type HealthRead,
  type IndexChange,
  type IndexJobRead,
  type IndexListRead,
  listIndexes,
  type MetricsTextRead,
  readHealth,
  readIndexJob,
  readMetricsText,
} from './admin.ts';
export {
  createClient,
  DEFAULT_DEADLINE_MS,
  type Run,
  RunRefused,
  type RunResult,
  type Sink,
  type WorkerPort,
} from './client.ts';
export { newQueryHandle } from './handle.ts';
export {
  type MetricSample,
  type Metrics,
  type MetricsText,
  parseMetrics,
  readSeries,
  type SeriesMark,
  type SeriesRead,
  seriesKey,
} from './metrics.ts';
export { classify, type State } from './outcome.ts';
export type { Failure, Released, RunEnd } from './protocol.ts';
export { readSchema, type SchemaRead } from './schema.ts';
