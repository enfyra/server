import type { ExecutorTuning } from '@enfyra/kernel';

export interface ExecutorWorkerMetricsSnapshot {
  id: number;
  pid: number | undefined;
  activeTasks: number;
  reservations: number;
  draining: boolean;
  ageMs: number;
  lastHeapRatio: number;
  lastRssBytes: number;
  contextStats: Record<string, number>;
}

export interface ExecutorPoolMetricsSnapshot {
  max: number;
  activeTasks: number;
  waitingTasks: number;
  workers: ExecutorWorkerMetricsSnapshot[];
}

export interface ExecutorMetricsSnapshot {
  tuning: ExecutorTuning;
  pool: ExecutorPoolMetricsSnapshot;
  taskDoneTotal: number;
  taskErrorTotal: number;
  taskTimeoutTotal: number;
  rotationsTotal: number;
  crashesTotal: number;
  avgTaskMs: number;
  p95TaskMs: number;
  p99TaskMs: number;
  avgQueueWaitMs: number;
  p95QueueWaitMs: number;
  p99QueueWaitMs: number;
  maxHeapRatio: number;
  runnerRssBytes: number;
}

export interface ExecutorMetricsReader {
  getMetrics(): ExecutorMetricsSnapshot;
  isInitialized(): boolean;
}
