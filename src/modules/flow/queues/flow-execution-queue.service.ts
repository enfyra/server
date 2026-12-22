import { Logger } from '../../../shared/logger';
import { Job, Queue, Worker } from 'bullmq';
import type Redis from 'ioredis';
import { appendFileSync, existsSync, mkdirSync, statSync } from 'node:fs';
import { dirname } from 'node:path';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { QueryBuilderService, type IsolatedExecutorService } from '@enfyra/kernel';
import type {
  ExecutorMetricsReader,
  ExecutorMetricsSnapshot,
} from '../../../shared/types/executor-metrics.types';
import type { FlowStepExecutor } from '../interfaces/flow-step-executor.interface';
import { RepoRegistryService, type RuntimeScriptRepairService } from '../../../engines/cache';
import {
  getErrorMessage,
  getErrorStack,
} from '../../../shared/utils/error.util';
import { WebsocketEmitService } from '../../websocket';
import { TDynamicContext } from '../../../shared/types';
import {
  FlowDefinition,
  FlowStep,
  FlowJobData,
} from '../../../shared/types/flow.types';
import {
  executeStepCore,
  getExecutableStepScript,
} from '../utils/step-executor.util';
import {
  DatabaseConfigService,
  DynamicContextFactory,
  EnvService,
  RuntimeMetricsCollectorService,
} from '../../../shared/services';
import { SYSTEM_QUEUES } from '../../../shared/utils/constant';
import { CACHE_IDENTIFIERS } from '../../../shared/utils/cache-events.constants';

const FLOW_WORKER_CLOSE_TIMEOUT_MS = 4000;
import { FlowExecutionHistoryService } from '../services/flow-execution-history.service';
import type {
  FlowExecutionHistoryId,
  FlowProgressSnapshot,
} from '../types/flow-execution-history.types';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';

const MAX_FLOW_DEPTH = 10;
const MAX_STEP_TIMEOUT = 300000;
const MAX_PAYLOAD_SIZE = 1024 * 1024;
const DEFAULT_MAX_CONCURRENCY_MULTIPLIER = 2;
const PROGRESS_UPDATE_MIN_INTERVAL_MS = 1500;
const CLEANUP_COOLDOWN_MS = 60_000;
const CLEANUP_CACHE_MAX_ENTRIES = 1000;

type FlowWorkerConcurrencyTuning = {
  mode: 'adaptive' | 'fixed';
  initial: number;
  min: number;
  max: number;
  intervalMs: number;
  maxEventLoopLagMs: number;
};

export class FlowExecutionQueueService {
  private readonly logger = new Logger(FlowExecutionQueueService.name);
  private readonly executorEngineService: FlowStepExecutor;
  private readonly repoRegistryService: RepoRegistryService;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly queryBuilderService: QueryBuilderService;
  private readonly websocketEmitService: WebsocketEmitService;
  private readonly dynamicContextFactory: DynamicContextFactory;
  private readonly envService: EnvService;
  private readonly readExecutorMetrics: () => ExecutorMetricsSnapshot;
  private readonly runtimeMetricsCollectorService?: RuntimeMetricsCollectorService;
  private readonly runtimeScriptRepairService?: RuntimeScriptRepairService;
  private readonly flowQueue: Queue;
  private readonly bullmqRedis?: Redis;
  private readonly flowExecutionHistoryService: FlowExecutionHistoryService;
  private readonly lastCleanupAt = new Map<string, number>();
  private readonly traceFile: string | undefined;
  private readonly flowWorkerEventLoopDelay = monitorEventLoopDelay({
    resolution: 20,
  });
  private worker?: Worker;
  private tuneInterval?: NodeJS.Timeout;
  private tuning?: FlowWorkerConcurrencyTuning;
  private currentConcurrency = 0;
  private idleTuneTicks = 0;

  constructor(deps: {
    executorEngineService: FlowStepExecutor;
    repoRegistryService: RepoRegistryService;
    runtimeRegistryService: RuntimeRegistryService;
    queryBuilderService: QueryBuilderService;
    websocketEmitService: WebsocketEmitService;
    dynamicContextFactory: DynamicContextFactory;
    envService: EnvService;
    executorMetricsReader?: ExecutorMetricsReader;
    isolatedExecutorService?: IsolatedExecutorService;
    runtimeMetricsCollectorService?: RuntimeMetricsCollectorService;
    runtimeScriptRepairService?: RuntimeScriptRepairService;
    flowQueue: Queue;
    bullmqRedis?: Redis;
  }) {
    this.executorEngineService = deps.executorEngineService;
    this.repoRegistryService = deps.repoRegistryService;
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.queryBuilderService = deps.queryBuilderService;
    this.websocketEmitService = deps.websocketEmitService;
    this.dynamicContextFactory = deps.dynamicContextFactory;
    this.envService = deps.envService;
    const metricsReader = deps.executorMetricsReader;
    this.readExecutorMetrics = metricsReader
      ? () => metricsReader.getMetrics()
      : () => deps.isolatedExecutorService!.getMetrics();
    if (deps.runtimeMetricsCollectorService !== undefined) {
      this.runtimeMetricsCollectorService = deps.runtimeMetricsCollectorService;
    }
    if (deps.runtimeScriptRepairService !== undefined) {
      this.runtimeScriptRepairService = deps.runtimeScriptRepairService;
    }
    if (deps.bullmqRedis !== undefined) {
      this.bullmqRedis = deps.bullmqRedis;
    }
    this.flowQueue = deps.flowQueue;
    this.flowExecutionHistoryService = new FlowExecutionHistoryService({
      queryBuilderService: this.queryBuilderService,
    });
    const traceFile = this.envService.get('FLOW_WORKER_TRACE_FILE');
    this.traceFile =
      traceFile &&
      (!existsSync(traceFile) || !statSync(traceFile).isDirectory())
        ? traceFile
        : undefined;
    if (this.traceFile) {
      mkdirSync(dirname(this.traceFile), { recursive: true });
    }
  }

  async init() {
    if (this.worker) return;

    const nodeName = this.envService.get('NODE_NAME') || 'enfyra';
    const tuning = this.resolveConcurrencyTuning();
    this.tuning = tuning;
    this.currentConcurrency = tuning.initial;
    this.worker = new Worker(
      SYSTEM_QUEUES.FLOW_EXECUTION,
      async (job: Job<FlowJobData>) => {
        const result = this.runtimeMetricsCollectorService
          ? await this.runtimeMetricsCollectorService.runWithQueryContext(
              'flow',
              () => this.process(job),
            )
          : await this.process(job);
        if (result && typeof result === 'object' && result.success === false) {
          throw new Error(result.error || 'Flow execution failed');
        }
        return result;
      },
      {
        prefix: nodeName,
        connection: this.bullmqRedis ?? {
          url: this.envService.get('REDIS_URI'),
          maxRetriesPerRequest: null,
        },
        concurrency: tuning.initial,
      },
    );

    this.worker.on('active', () => {
      this.ensureAdaptiveTuningRunning();
    });
    this.worker.on('failed', (job, err) => {
      const data = job?.data as FlowJobData | undefined;
      const progress = this.getJobProgressSnapshot(job);
      this.logger.error(
        {
          message: `Flow job ${job?.id ?? 'unknown'} failed`,
          jobId: job?.id,
          jobName: job?.name,
          flowId: data?.flowId,
          flowName: data?.flowName,
          sourceFlowId: (data as any)?.sourceFlowId,
          sourceFlowName: (data as any)?.sourceFlowName,
          sourceStepKey: (data as any)?.sourceStepKey,
          currentStep: progress?.currentStep,
          failedStep: progress?.failedStep,
          completedStepCount: progress?.completedSteps?.length,
          attemptsMade: job?.attemptsMade,
          failedReason: job?.failedReason,
        },
        err,
      );
    });
    this.worker.on('completed', (job) => {
      this.logger.debug(`Flow job ${job.id} completed`);
    });
    this.worker.on('error', (err) => {
      this.logger.error(`Flow queue worker error: ${err.message}`);
    });
    this.logger.log(
      `Flow queue worker started on ${SYSTEM_QUEUES.FLOW_EXECUTION} with concurrency ${tuning.initial}`,
    );
  }

  private resolveConcurrencyTuning(): FlowWorkerConcurrencyTuning {
    const configured = this.envService.get('FLOW_WORKER_CONCURRENCY');
    const executorWorkers =
      this.readExecutorMetrics().tuning.maxConcurrentWorkers;
    const sqlPoolMax = this.envService.get('SQL_POOL_MAX') || 4;
    const computed = Math.max(
      1,
      Math.min(sqlPoolMax + 1, executorWorkers * 2 + 1),
    );
    const initial = configured || computed;
    const min = Math.min(
      initial,
      this.envService.get('FLOW_WORKER_CONCURRENCY_MIN') || initial,
    );
    const configuredMax = this.envService.get('FLOW_WORKER_CONCURRENCY_MAX');
    const defaultMax = Math.max(
      initial,
      Math.min(32, initial * DEFAULT_MAX_CONCURRENCY_MULTIPLIER),
    );
    const max = Math.max(initial, configuredMax || defaultMax);
    return {
      mode: this.envService.get('FLOW_WORKER_CONCURRENCY_MODE'),
      initial,
      min,
      max,
      intervalMs: this.envService.get('FLOW_WORKER_TUNE_INTERVAL_MS'),
      maxEventLoopLagMs: this.envService.get(
        'FLOW_WORKER_TUNE_MAX_EVENT_LOOP_LAG_MS',
      ),
    };
  }

  private ensureAdaptiveTuningRunning(): void {
    if (this.tuneInterval) return;
    this.startAdaptiveConcurrencyTuning();
  }

  private pauseAdaptiveConcurrencyTuning(): void {
    if (this.tuneInterval) {
      clearInterval(this.tuneInterval);
      delete this.tuneInterval;
    }
    this.flowWorkerEventLoopDelay.disable();
    this.idleTuneTicks = 0;
  }

  private startAdaptiveConcurrencyTuning(): void {
    const tuning = this.tuning;
    if (!this.worker || !tuning || tuning.mode === 'fixed') return;
    if (tuning.max <= tuning.min || this.tuneInterval) return;

    this.flowWorkerEventLoopDelay.enable();
    this.tuneInterval = setInterval(() => {
      void this.tuneWorkerConcurrency().catch((error) => {
        this.logger.warn(
          `Flow worker concurrency tuning failed: ${getErrorMessage(error)}`,
        );
      });
    }, tuning.intervalMs);
    this.tuneInterval.unref?.();
  }

  private async tuneWorkerConcurrency(): Promise<void> {
    const worker = this.worker;
    const tuning = this.tuning;
    if (!worker || !tuning || tuning.mode !== 'adaptive') return;

    const counts = await this.flowQueue.getJobCounts(
      'waiting',
      'active',
      'delayed',
    );
    const waiting = counts.waiting ?? 0;
    const active = counts.active ?? 0;
    const delayed = counts.delayed ?? 0;
    if (
      waiting === 0 &&
      active === 0 &&
      delayed === 0 &&
      this.currentConcurrency <= tuning.min
    ) {
      this.pauseAdaptiveConcurrencyTuning();
      return;
    }
    const eventLoopLagMs = this.readAndResetFlowWorkerEventLoopLag();
    const executorMetrics = this.readExecutorMetrics();
    const executorWaiting = executorMetrics.pool.waitingTasks;
    const current = this.currentConcurrency;
    let next = current;

    const backlogPressure =
      waiting > current * 8 || (waiting > current && active >= current);
    const hasHeadroom =
      eventLoopLagMs < tuning.maxEventLoopLagMs && executorWaiting === 0;
    const eventLoopPressure = eventLoopLagMs > tuning.maxEventLoopLagMs * 1.6;

    if (eventLoopPressure && current > tuning.min) {
      next = Math.max(tuning.min, current - 1);
      this.idleTuneTicks = 0;
    } else if (backlogPressure && hasHeadroom && current < tuning.max) {
      next = Math.min(tuning.max, current + 1);
      this.idleTuneTicks = 0;
    } else if (waiting === 0 && delayed === 0 && active < current / 2) {
      this.idleTuneTicks += 1;
      if (this.idleTuneTicks >= 3 && current > tuning.min) {
        next = Math.max(tuning.min, current - 1);
        this.idleTuneTicks = 0;
      }
    } else {
      this.idleTuneTicks = 0;
    }

    if (next === current) return;

    worker.concurrency = next;
    this.currentConcurrency = next;
    this.trace('flow-worker-concurrency', {
      previous: current,
      next,
      waiting,
      active,
      delayed,
      eventLoopLagMs,
      executorWaiting,
    });
    this.logger.log(
      `Flow worker concurrency tuned ${current} -> ${next} (waiting=${waiting}, active=${active}, eventLoopLagMs=${eventLoopLagMs.toFixed(1)})`,
    );
  }

  private readAndResetFlowWorkerEventLoopLag(): number {
    const mean = this.flowWorkerEventLoopDelay.mean / 1e6;
    this.flowWorkerEventLoopDelay.reset();
    return Number.isFinite(mean) ? mean : 0;
  }

  private trace(event: string, data: Record<string, any>): void {
    if (!this.traceFile) return;
    appendFileSync(
      this.traceFile,
      JSON.stringify({ event, ts: Date.now(), ...data }) + '\n',
    );
  }

  async onDestroy() {
    if (this.tuneInterval) {
      clearInterval(this.tuneInterval);
      delete this.tuneInterval;
    }
    this.flowWorkerEventLoopDelay.disable();

    const worker = this.worker;
    delete this.worker;
    if (!worker) return;

    let timer: ReturnType<typeof setTimeout> | undefined;
    let timedOut = false;
    try {
      await Promise.race([
        worker.close(),
        new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            timedOut = true;
            resolve();
          }, FLOW_WORKER_CLOSE_TIMEOUT_MS);
          timer.unref?.();
        }),
      ]);
      if (timedOut) {
        this.logger.warn(
          `Flow worker did not close within ${FLOW_WORKER_CLOSE_TIMEOUT_MS}ms; forcing close`,
        );
        void worker.close(true).catch(() => undefined);
      }
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  async process(job: Job<FlowJobData>): Promise<any> {
    const processStarted = Date.now();
    const {
      flowId,
      flowName,
      payload,
      triggeredBy,
      depth = 0,
      visitedFlowIds = [],
    } = job.data;

    if (depth > MAX_FLOW_DEPTH) {
      throw new Error(
        `Max flow nesting depth (${MAX_FLOW_DEPTH}) exceeded for flow ${flowName || flowId}`,
      );
    }

    if (payload && JSON.stringify(payload).length > MAX_PAYLOAD_SIZE) {
      throw new Error(
        `Flow payload exceeds maximum size of ${MAX_PAYLOAD_SIZE} bytes`,
      );
    }

    const resolveStarted = Date.now();
    const flow = flowId != null && flowId !== ''
      ? this.getFlowById(flowId)
      : this.getFlowByName(flowName);
    const resolveFlowMs = Date.now() - resolveStarted;

    if (!flow) {
      throw new Error(`Flow ${flowName || flowId} not found`);
    }

    if (visitedFlowIds.includes(flow.id)) {
      throw new Error(
        `Circular flow detected: flow "${flow.name}" (${flow.id}) already visited`,
      );
    }

    const currentVisited = [...visitedFlowIds, flow.id];
    const executionId = String(job.id ?? `${flow.id}:${Date.now()}`);

    this.emitFlowEvent(triggeredBy, {
      executionId,
      flowId: flow.id,
      flowName: flow.name,
      status: 'pending',
    });

    const startTime = Date.now();
    this.runtimeMetricsCollectorService?.startFlow(flow.id, flow.name);
    const executionHistoryId = await this.flowExecutionHistoryService.start(
      flow,
      payload,
      triggeredBy,
      startTime,
    );

    try {
      this.emitFlowEvent(triggeredBy, {
        executionId,
        flowId: flow.id,
        flowName: flow.name,
        status: 'running',
      });

      const executeFlowStarted = Date.now();
      const result = await this.executeFlow(
        flow,
        payload,
        triggeredBy,
        executionId,
        job,
        depth,
        currentVisited,
        executionHistoryId,
      );
      const executeFlowMs = Date.now() - executeFlowStarted;

      const historyEnqueueStarted = Date.now();
      await this.flowExecutionHistoryService.finalize(
        flow,
        payload,
        triggeredBy,
        executionHistoryId,
        {
          status: 'completed',
          startedAt: new Date(startTime),
          completedAt: new Date(),
          duration: Date.now() - startTime,
          completedSteps: result.completedSteps,
          currentStep: result.context?.$meta?.currentStep || null,
        },
      );
      const historyEnqueueMs = Date.now() - historyEnqueueStarted;

      this.emitFlowEvent(triggeredBy, {
        executionId,
        flowId: flow.id,
        flowName: flow.name,
        status: 'completed',
        duration: Date.now() - startTime,
      });

      this.cleanupOldExecutions(flow).catch((err) =>
        this.logger.warn(
          `Cleanup failed for flow ${flow.name}: ${err.message}`,
        ),
      );
      this.runtimeMetricsCollectorService?.completeFlow({
        flowId: flow.id,
        flowName: flow.name,
        durationMs: Date.now() - startTime,
        status: 'completed',
      });
      this.trace('flow_job', {
        jobId: job.id,
        flowId: flow.id,
        flowName: flow.name,
        status: 'completed',
        resolveFlowMs,
        executeFlowMs,
        historyEnqueueMs,
        totalMs: Date.now() - processStarted,
      });
      return { success: true, executionId };
    } catch (error) {
      const progress = this.getFailureProgressSnapshot(error, job);
      const historyEnqueueStarted = Date.now();
      await this.flowExecutionHistoryService.finalize(
        flow,
        payload,
        triggeredBy,
        executionHistoryId,
        {
          status: 'failed',
          startedAt: new Date(startTime),
          completedAt: new Date(),
          duration: Date.now() - startTime,
          completedSteps: progress?.completedSteps || [],
          currentStep: progress?.currentStep || null,
          error: {
            message: getErrorMessage(error),
            stack: getErrorStack(error),
            currentStep: progress?.currentStep || null,
            failedStep: progress?.failedStep || progress?.currentStep || null,
          },
        },
      );
      const historyEnqueueMs = Date.now() - historyEnqueueStarted;
      const duration = Date.now() - startTime;

      this.logger.error(
        {
          message: `Flow "${flow.name}" failed`,
          jobId: job.id,
          executionId,
          flowId: flow.id,
          flowName: flow.name,
          currentStep: progress?.currentStep,
          failedStep: progress?.failedStep || progress?.currentStep,
          completedStepCount: progress?.completedSteps?.length || 0,
          durationMs: duration,
          triggeredBy: triggeredBy?.id || null,
        },
        error,
      );

      this.emitFlowEvent(triggeredBy, {
        executionId,
        flowId: flow.id,
        flowName: flow.name,
        status: 'failed',
        duration,
        error: getErrorMessage(error),
      });

      this.cleanupOldExecutions(flow).catch((err) =>
        this.logger.warn(
          `Cleanup failed for flow ${flow.name}: ${getErrorMessage(err)}`,
        ),
      );
      this.runtimeMetricsCollectorService?.completeFlow({
        flowId: flow.id,
        flowName: flow.name,
        durationMs: duration,
        status: 'failed',
      });
      this.trace('flow_job', {
        jobId: job.id,
        flowId: flow.id,
        flowName: flow.name,
        status: 'failed',
        resolveFlowMs,
        historyEnqueueMs,
        totalMs: Date.now() - processStarted,
        currentStep: progress?.currentStep,
        failedStep: progress?.failedStep || progress?.currentStep,
        error: getErrorMessage(error),
      });
      return { success: false, executionId, error: getErrorMessage(error) };
    }
  }

  private emitFlowEvent(triggeredBy: any, data: any) {
    if (!triggeredBy?.id) return;
    this.websocketEmitService.emitToUser(
      triggeredBy.id,
      'flow:execution',
      data,
    );
  }

  private async cleanupOldExecutions(flow: FlowDefinition): Promise<void> {
    const flowKey = String(flow.id);
    const now = Date.now();
    const lastRun = this.lastCleanupAt.get(flowKey);
    if (lastRun !== undefined && now - lastRun < CLEANUP_COOLDOWN_MS) {
      return;
    }
    if (this.lastCleanupAt.has(flowKey)) {
      this.lastCleanupAt.delete(flowKey);
    }
    this.lastCleanupAt.set(flowKey, now);
    while (this.lastCleanupAt.size > CLEANUP_CACHE_MAX_ENTRIES) {
      const oldest = this.lastCleanupAt.keys().next().value;
      if (oldest === undefined) break;
      this.lastCleanupAt.delete(oldest);
    }
    const maxExecutions = flow.maxExecutions || 100;
    const pkField = DatabaseConfigService.getPkField();
    try {
      const countResult = await this.queryBuilderService.find({
        table: 'enfyra_flow_execution',
        filter: { flow: { _eq: flow.id } },
        fields: [pkField],
        limit: 1,
        meta: 'filterCount',
      });
      const total = countResult.meta?.filterCount ?? 0;
      if (total <= maxExecutions) return;

      const deleteCount = Math.min(total - maxExecutions, 200);
      const oldResult = await this.queryBuilderService.find({
        table: 'enfyra_flow_execution',
        filter: { flow: { _eq: flow.id } },
        sort: ['startedAt'],
        fields: [pkField],
        limit: deleteCount,
      });

      const rows = (oldResult.data ?? []) as Array<Record<string, unknown>>;
      const idsToDelete = rows
        .map((record) => record[pkField] ?? record.id ?? record._id)
        .filter(
          (id): id is string | number =>
            typeof id === 'string' || typeof id === 'number',
        );
      if (idsToDelete.length === 0) return;

      const qb = this.queryBuilderService as {
        deleteMany?: (
          table: string,
          ids: Array<string | number>,
          idField?: string,
        ) => Promise<unknown>;
        delete: (table: string, id: string | number) => Promise<unknown>;
      };
      if (typeof qb.deleteMany === 'function') {
        await qb.deleteMany('enfyra_flow_execution', idsToDelete, pkField);
      } else {
        for (const recordId of idsToDelete) {
          await qb.delete('enfyra_flow_execution', recordId);
        }
      }
      if (total - maxExecutions > 200) {
        this.lastCleanupAt.delete(flowKey);
      }
    } catch (err) {
      this.logger.warn(
        `Failed to cleanup old executions for flow ${flow.name}: ${(err as Error).message}`,
      );
    }
  }

  private async executeFlow(
    flow: FlowDefinition,
    payload: any,
    triggeredBy: any,
    executionId: number | string,
    job: Job<FlowJobData>,
    depth: number,
    visitedFlowIds: (number | string)[],
    executionHistoryId: FlowExecutionHistoryId,
  ): Promise<{ context: any; completedSteps: any[] }> {
    const flowContext: any = {
      $payload: payload || {},
      $last: null,
      $meta: {
        flowId: flow.id,
        flowName: flow.name,
        executionId,
        depth,
        startedAt: new Date().toISOString(),
      },
    };

    const ctx = this.dynamicContextFactory.createFlow({
      payload,
      user: triggeredBy || null,
    }) as TDynamicContext;

    ctx.$repos = this.repoRegistryService.createReposProxy(ctx);
    (ctx as any).$flow = flowContext;
    (ctx as any).$trigger = async (
      flowIdOrName: string | number,
      triggerPayload?: any,
    ) => {
      const targetFlow =
        this.getFlowById(flowIdOrName) ??
        this.getFlowByName(String(flowIdOrName));
      if (!targetFlow) throw new Error(`Flow "${flowIdOrName}" not found`);
      if (targetFlow.isEnabled === false || (targetFlow as any).isEnabled === 0) {
        throw new Error(`Flow "${targetFlow.name}" is disabled`);
      }
      const sourceStepKey = (ctx as any).$flow?.$meta?.currentStep;
      await this.flowQueue.add(
        `flow:${targetFlow.name}`,
        {
          flowId: targetFlow.id,
          flowName: targetFlow.name,
          payload: triggerPayload,
          depth: depth + 1,
          visitedFlowIds,
          sourceFlowId: flow.id,
          sourceFlowName: flow.name,
          sourceStepKey,
        },
        {
          attempts: 1,
          removeOnComplete: { count: 200, age: 3600 * 24 },
          removeOnFail: { count: 500, age: 3600 * 24 * 7 },
        },
      );
      this.ensureAdaptiveTuningRunning();
      return {
        triggered: true,
        flowId: targetFlow.id,
        flowName: targetFlow.name,
      };
    };

    const completedSteps: any[] = [];
    const allSteps = [...(flow.steps || [])].sort(
      (a, b) => (a as any).stepOrder - (b as any).stepOrder,
    );
    const rootSteps = allSteps.filter((s) => !(s as any).parentId);

    const getChildren = (parentId: number | string, branch: string) =>
      allSteps.filter(
        (s) =>
          (s as any).parentId &&
          String((s as any).parentId) === String(parentId) &&
          (s as any).branch === branch,
      );

    const configuredBudget = Number(flow.timeout);
    const deadline = Number.isFinite(configuredBudget) && configuredBudget > 0 ? performance.now() + configuredBudget : null;
    const remainingBudget = () => {
      if (deadline === null) return undefined;
      const remaining = Math.ceil(deadline - performance.now());
      if (remaining <= 0) throw new Error(`Flow "${flow.name}" timed out`);
      return remaining;
    };
    let lastProgressAt = 0;
    const runStep = async (step: FlowStep): Promise<void> => {
      if (!step.isEnabled) return;

      flowContext.$meta.currentStep = step.key;
      const stepStart = Date.now();
      const stepStartedProgress = {
        completedSteps,
        currentStep: step.key,
        totalSteps: allSteps.length,
      };
      await this.flowExecutionHistoryService.updateProgress(
        flow,
        executionHistoryId,
        stepStartedProgress,
      );

      let completed = false;
      const complete = async (result: any, retries?: number) => {
        remainingBudget();
        completed = true;
        flowContext[step.key] = result;
        flowContext.$last = result;
        const entry: any = { key: step.key, type: step.type, duration: Date.now() - stepStart, ...(retries ? { retries } : {}) };
        if (step.type === 'condition') entry.branch = result ? 'true' : 'false';
        completedSteps.push(entry);
        if (step.type === 'condition') {
          for (const child of getChildren(step.id, entry.branch)) await runStep(child);
        }
      };
      try {
        remainingBudget();
        const executeStepStarted = Date.now();
        const result = await this.executeStep(step, ctx, (flow as any).timeout, remainingBudget());
        const executeStepMs = Date.now() - executeStepStarted;
        this.trace('flow_step', {
          jobId: job.id,
          executionId,
          flowId: flow.id,
          flowName: flow.name,
          stepKey: step.key,
          stepType: step.type,
          status: 'completed',
          updateCurrentStepMs: 0,
          executeStepMs,
          totalMs: Date.now() - stepStart,
        });

        await complete(result);

        const nowMs = Date.now();
        if (
          lastProgressAt === 0 ||
          nowMs - lastProgressAt >= PROGRESS_UPDATE_MIN_INTERVAL_MS
        ) {
          lastProgressAt = nowMs;
          job
            .updateProgress({
              completedSteps,
              currentStep: step.key,
              totalSteps: allSteps.length,
            })
            .catch(() => {});
        }
        this.runtimeMetricsCollectorService?.recordFlowStep({
          flowId: flow.id,
          flowName: flow.name,
          stepKey: step.key,
          durationMs: Date.now() - stepStart,
        });
      } catch (error: any) {
        if (completed) throw error;
        this.trace('flow_step', {
          jobId: job.id,
          executionId,
          flowId: flow.id,
          flowName: flow.name,
          stepKey: step.key,
          stepType: step.type,
          status: 'failed',
          updateCurrentStepMs: 0,
          totalMs: Date.now() - stepStart,
          error: getErrorMessage(error),
        });
        try {
          const failureProgress = {
            completedSteps,
            currentStep: step.key,
            failedStep: step.key,
            totalSteps: allSteps.length,
          };
          (error as any).flowProgress = failureProgress;
          await job.updateProgress(failureProgress).catch(() => {});
          await this.flowExecutionHistoryService.updateProgress(
            flow,
            executionHistoryId,
            failureProgress,
          );
        } catch {}
        this.runtimeMetricsCollectorService?.recordFlowStep({
          flowId: flow.id,
          flowName: flow.name,
          stepKey: step.key,
          durationMs: Date.now() - stepStart,
          failed: true,
        });
        remainingBudget();
        if (step.onError === 'retry' && (step as any).retryAttempts > 0) {
          const retryAttempts = (step as any).retryAttempts as number;
          let retrySuccess = false;
          let lastError: any = error;
          for (let i = 0; i < retryAttempts; i++) {
            try {
              const backoffMs = Math.min(1000 * Math.pow(2, i), 30000, remainingBudget() ?? Infinity);
              await new Promise((r) => setTimeout(r, backoffMs));
              const result = await this.executeStep(step, ctx, (flow as any).timeout, remainingBudget());
              await complete(result, i + 1);
              retrySuccess = true;
              break;
            } catch (retryErr: any) {
              if (completed) throw retryErr;
              lastError = retryErr;
              remainingBudget();
              if (i === retryAttempts - 1) {
                this.logger.warn(
                  `Step "${step.key}" failed after ${retryAttempts} retries: ${retryErr.message}`,
                );
              }
            }
          }
          if (!retrySuccess) throw lastError;
        } else if (step.onError === 'skip') {
          flowContext[step.key] = {
            error: getErrorMessage(error),
            skipped: true,
          };
          flowContext.$last = flowContext[step.key];
          completedSteps.push({
            key: step.key,
            type: step.type,
            status: 'skipped',
            error: getErrorMessage(error),
            duration: Date.now() - stepStart,
          });
          return;
        } else {
          throw error;
        }
      }
    };

    for (const step of rootSteps) {
      await runStep(step);
    }

    return { context: flowContext, completedSteps };
  }

  private getJobProgressSnapshot(
    job?: Job<FlowJobData> | null,
  ): FlowProgressSnapshot | null {
    const progress = job?.progress;
    if (!progress || typeof progress !== 'object') return null;
    return progress as FlowProgressSnapshot;
  }

  private getFailureProgressSnapshot(
    error: unknown,
    job: Job<FlowJobData>,
  ): FlowProgressSnapshot | null {
    const errorProgress = (error as any)?.flowProgress;
    if (errorProgress && typeof errorProgress === 'object') {
      return errorProgress as FlowProgressSnapshot;
    }
    return this.getJobProgressSnapshot(job);
  }

  private async executeStep(
    step: FlowStep,
    ctx: TDynamicContext,
    flowTimeout: number,
    remainingMs?: number,
  ): Promise<unknown> {
    const raw = step.timeout || flowTimeout || 5000;
    const timeout = Math.min(Math.max(raw, 1), MAX_STEP_TIMEOUT, remainingMs ?? Infinity);
    const script = getExecutableStepScript(step);

    return executeStepCore({
      type: step.type,
      stepKey: step.key,
      ...script,
      timeout,
      ctx,
      executorEngineService: this.executorEngineService,
      onCompiledCodeRepair: () =>
        this.runtimeScriptRepairService?.repairFlowStepScriptRecord(step),
    });
  }

  private getFlows(): FlowDefinition[] {
    return this.runtimeRegistryService.requireActiveData<FlowDefinition[]>(
      CACHE_IDENTIFIERS.FLOW,
    );
  }

  private getFlowById(
    id: number | string | undefined | null,
  ): FlowDefinition | null {
    if (id === undefined || id === null || id === '') return null;
    const idStr = String(id);
    return (
      this.getFlows().find(
        (flow) =>
          flow.id === id || flow.id === Number(id) || String(flow.id) === idStr,
      ) || null
    );
  }

  private getFlowByName(
    name: string | undefined | null,
  ): FlowDefinition | null {
    if (!name) return null;
    return this.getFlows().find((flow) => flow.name === name) || null;
  }
}
