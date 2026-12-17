import { asClass, asFunction } from 'awilix';
import type { Cradle } from '../cradle';
import {
  computeEngineTuning,
  createEnfyraKernel,
  getEffectiveCpuCount,
  getEffectiveMemoryBytes,
  type EnfyraKernel,
  type ExecutorWorkerCrashRecord,
} from '@enfyra/kernel';
import { RuntimeScriptExecutorService } from '../../engines/cache';
import { env } from '../../env';
import { Logger } from '../../shared/logger';
import { recordSystemError, recordUserLog } from '../../shared/runtime-log-buffer';
import { createCacheQueryTracingProxy } from '../../shared/cache-verbose-trace';
import type {
  ExecutorMetricsReader,
  ExecutorMetricsSnapshot,
} from '../../shared/types/executor-metrics.types';

const executorLogger = new Logger('IsolatedExecutorService');
const activatedExecutorKernels = new WeakSet<EnfyraKernel>();

function buildIdleExecutorMetrics(): ExecutorMetricsSnapshot {
  const tuning = computeEngineTuning({
    logicalCpuCount: Number(getEffectiveCpuCount()),
    totalMemoryBytes: Number(getEffectiveMemoryBytes()),
    serverWorkerCount: env.ENFYRA_SERVER_WORKERS,
  });
  return {
    tuning,
    pool: {
      max: tuning.maxConcurrentWorkers,
      activeTasks: 0,
      waitingTasks: 0,
      workers: [],
    },
    taskDoneTotal: 0,
    taskErrorTotal: 0,
    taskTimeoutTotal: 0,
    rotationsTotal: 0,
    crashesTotal: 0,
    avgTaskMs: 0,
    p95TaskMs: 0,
    p99TaskMs: 0,
    avgQueueWaitMs: 0,
    p95QueueWaitMs: 0,
    p99QueueWaitMs: 0,
    maxHeapRatio: 0,
    runnerRssBytes: 0,
  };
}

export function logExecutorWorkerCrash(
  record: ExecutorWorkerCrashRecord,
): void {
  const correlationId = record.activeTasks.find(
    (task) => task.correlationId,
  )?.correlationId;
  executorLogger.warn({
    systemError: true,
    message: 'Executor worker crashed',
    correlationId,
    data: record,
  });
}

export const kernelExecutorRegisters = {
  enfyraKernel: asFunction((cradle: Cradle) =>
    createEnfyraKernel({
      knexService: cradle.knexService,
      mongoService: cradle.mongoService,
      databaseConfigService: cradle.databaseConfigService,
      runtimeMetricsCollectorService: cradle.runtimeMetricsCollectorService,
      lazyRef: cradle.lazyRef,
      getPackageCacheService: () => ({
        getPackages: () => cradle.runtimeRegistryService.getPackages(),
      }),
      getPackageCdnLoaderService: () => cradle.packageCdnLoaderService,
      serverWorkerCount: env.ENFYRA_SERVER_WORKERS,
      lazySpawn: env.EXECUTOR_LAZY_SPAWN,
      minWarmWorkers: env.EXECUTOR_MIN_WARM_WORKERS,
      idleReapMs: env.EXECUTOR_IDLE_REAP_MS,
      burstConcurrencyThreshold: env.EXECUTOR_BURST_CONCURRENCY,
      packageRuntimeIdleReapMs: env.EXECUTOR_PACKAGE_IDLE_REAP_MS,
      ...(env.EXECUTOR_SCRIPT_CACHE_MAX_BYTES !== undefined
        ? { scriptCacheMaxBytes: env.EXECUTOR_SCRIPT_CACHE_MAX_BYTES }
        : {}),
      onExecutorWorkerCrash: logExecutorWorkerCrash,
      onExecutionFinished: (record) => {
        const block =
          record.diagnostics.scriptBlocks.find((item) => item.type === 'handler' && item.scriptId)
          ?? record.diagnostics.scriptBlocks.find((item) => item.type === 'handler')
          ?? record.diagnostics.scriptBlocks.find((item) => item.scriptId)
          ?? record.diagnostics.scriptBlocks[0];
        const statusCode =
          record.statusCode ??
          (!record.error &&
          (block?.type === 'handler' ||
            block?.type === 'preHook' ||
            block?.type === 'postHook')
            ? 200
            : undefined);
        const metadata = { component: 'Script', correlationId: record.diagnostics.correlationId, sourceKind: block?.type, sourceId: block?.scriptId, statusCode, truncated: record.logsTruncated };
        recordUserLog(record.logs, metadata);
        const promiseDiagnostics = (record as typeof record & {
          promiseDiagnostics?: Record<string, unknown>;
        }).promiseDiagnostics;
        if (record.error && (
          promiseDiagnostics || !record.statusCode || record.statusCode >= 500
        )) {
          recordSystemError(record.error.message ?? 'Script execution failed', {
            ...metadata,
            ...record.error,
            details: record.diagnostics,
            ...(promiseDiagnostics ? { promiseDiagnostics } : {}),
          });
        }
      },
    }),
  )
    .singleton()
    .disposer((kernel) => kernel.onDestroy()),
  queryBuilderService: asFunction((cradle: Cradle) =>
    createCacheQueryTracingProxy(cradle.enfyraKernel.queryBuilderService),
  ).singleton(),
  isolatedExecutorService: asFunction((cradle: Cradle) => {
    const kernel = cradle.enfyraKernel;
    activatedExecutorKernels.add(kernel);
    return kernel.isolatedExecutorService;
  })
    .singleton()
    .disposer((service) => service.onDestroy()),
  executorMetricsReader: asFunction((cradle: Cradle): ExecutorMetricsReader => ({
    isInitialized: () => activatedExecutorKernels.has(cradle.enfyraKernel),
    getMetrics: () =>
      activatedExecutorKernels.has(cradle.enfyraKernel)
        ? (cradle.enfyraKernel.isolatedExecutorService.getMetrics() as ExecutorMetricsSnapshot)
        : buildIdleExecutorMetrics(),
  })).singleton(),
  kernelExecutorEngineService: asFunction((cradle: Cradle) => {
    const kernel = cradle.enfyraKernel;
    activatedExecutorKernels.add(kernel);
    return kernel.executorEngineService;
  }).singleton(),
  executorEngineService: asClass(RuntimeScriptExecutorService).singleton(),
} as const;
