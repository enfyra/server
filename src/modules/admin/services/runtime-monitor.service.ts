import { Logger } from '../../../shared/logger';
import {
  ENFYRA_ADMIN_ROOT_WEBSOCKET_ROOM,
  ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
  ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM,
} from '../../../shared/utils/constant';
import { DynamicWebSocketGateway } from '../../websocket';
import {
  RuntimeMetricsCollectorService,
  ClusterTelemetryService,
} from '../../../shared/services';
import type { IsolatedExecutorService } from '@enfyra/kernel';
import type {
  ExecutorMetricsReader,
  ExecutorMetricsSnapshot,
} from '../../../shared/types/executor-metrics.types';
import type { RedisPubSubService } from '../../../engines/cache/services/redis-pubsub.service';
import { RuntimeProcessMetricsService } from './runtime-process-metrics.service';
import { RuntimeQueueMetricsService } from './runtime-queue-metrics.service';
import { RuntimeDbMetricsService } from './runtime-db-metrics.service';
import { RedisAdminService } from './redis-admin.service';
import type { RuntimeMetricsSnapshot } from '../types/runtime-monitor.types';

const SAMPLE_INTERVAL_MS = 2000;
const REDIS_SAMPLE_INTERVAL_MS = 5000;
const CLUSTER_APP_TTL_MS = SAMPLE_INTERVAL_MS * 5;
const VIEWER_ACTIVE_TTL_MS = 30_000;
const VIEWER_BROADCAST_INTERVAL_MS = 15_000;
const METRICS_TELEMETRY_NAMESPACE = 'runtime-monitor:metrics';
const VIEWER_ACTIVE_CHANNEL = 'runtime-monitor:viewer-active';

export class RuntimeMonitorService {
  private readonly logger = new Logger(RuntimeMonitorService.name);
  private readonly dynamicWebSocketGateway: DynamicWebSocketGateway;
  private readonly readExecutorMetrics: () => ExecutorMetricsSnapshot;
  private readonly runtimeMetricsCollectorService: RuntimeMetricsCollectorService;
  private readonly clusterTelemetryService: ClusterTelemetryService;
  private readonly runtimeProcessMetricsService: RuntimeProcessMetricsService;
  private readonly runtimeQueueMetricsService: RuntimeQueueMetricsService;
  private readonly runtimeDbMetricsService: RuntimeDbMetricsService;
  private readonly redisAdminService: RedisAdminService;
  private readonly redisPubSubService?: RedisPubSubService;
  private timer: ReturnType<typeof setInterval> | undefined;
  private sampling = false;
  private destroyed = false;
  private samplePromise: Promise<void> | undefined;
  private averageReset?: Promise<void>;
  private lastRedisSampleAt = 0;
  private viewerActiveUntil = 0;
  private lastViewerBroadcastAt = 0;
  private viewerActiveHandler?: (channel: string, message: string) => void;

  constructor(deps: {
    dynamicWebSocketGateway: DynamicWebSocketGateway;
    executorMetricsReader?: ExecutorMetricsReader;
    isolatedExecutorService?: IsolatedExecutorService;
    runtimeMetricsCollectorService: RuntimeMetricsCollectorService;
    clusterTelemetryService: ClusterTelemetryService;
    runtimeProcessMetricsService: RuntimeProcessMetricsService;
    runtimeQueueMetricsService: RuntimeQueueMetricsService;
    runtimeDbMetricsService: RuntimeDbMetricsService;
    redisAdminService: RedisAdminService;
    redisPubSubService?: RedisPubSubService;
  }) {
    this.dynamicWebSocketGateway = deps.dynamicWebSocketGateway;
    const metricsReader = deps.executorMetricsReader;
    this.readExecutorMetrics = metricsReader
      ? () => metricsReader.getMetrics()
      : () => deps.isolatedExecutorService!.getMetrics();
    this.runtimeMetricsCollectorService = deps.runtimeMetricsCollectorService;
    this.clusterTelemetryService = deps.clusterTelemetryService;
    this.runtimeProcessMetricsService = deps.runtimeProcessMetricsService;
    this.runtimeQueueMetricsService = deps.runtimeQueueMetricsService;
    this.runtimeDbMetricsService = deps.runtimeDbMetricsService;
    this.redisAdminService = deps.redisAdminService;
    if (deps.redisPubSubService !== undefined) {
      this.redisPubSubService = deps.redisPubSubService;
    }
  }

  markViewerActive(options?: { broadcast?: boolean }): void {
    const now = Date.now();
    this.viewerActiveUntil = Math.max(
      this.viewerActiveUntil,
      now + VIEWER_ACTIVE_TTL_MS,
    );
    if (
      options?.broadcast !== false &&
      this.redisPubSubService &&
      now - this.lastViewerBroadcastAt >= 1000
    ) {
      this.lastViewerBroadcastAt = now;
      void this.redisPubSubService
        .publish(VIEWER_ACTIVE_CHANNEL, { at: now })
        .catch(() => {});
    }
  }

  start(): void {
    if (this.timer) return;
    this.destroyed = false;
    this.runtimeProcessMetricsService.enable();
    this.averageReset = this.runtimeProcessMetricsService
      .resetAverages()
      .catch((error) => {
        this.logger.warn(
          `Runtime metrics average reset failed: ${error.message}`,
        );
      });
    if (this.redisPubSubService && !this.viewerActiveHandler) {
      this.viewerActiveHandler = () => {
        if (this.destroyed) return;
        const wasIdle = Date.now() >= this.viewerActiveUntil;
        this.markViewerActive({ broadcast: false });
        if (wasIdle && !this.sampling) {
          this.emitSample({ force: true }).catch(() => {});
        }
      };
      this.redisPubSubService.subscribeWithHandler(
        VIEWER_ACTIVE_CHANNEL,
        this.viewerActiveHandler,
      );
    }
    this.timer = setInterval(() => {
      this.emitSample().catch((error) => {
        this.logger.warn(`Runtime metrics sample failed: ${error.message}`);
      });
    }, SAMPLE_INTERVAL_MS);
    this.timer.unref?.();
    this.emitSample().catch(() => {});
  }

  async onDestroy(): Promise<void> {
    this.destroyed = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
    if (this.viewerActiveHandler && this.redisPubSubService) {
      this.redisPubSubService.unsubscribeHandler?.(
        VIEWER_ACTIVE_CHANNEL,
        this.viewerActiveHandler,
      );
      delete this.viewerActiveHandler;
    }
    const pending = [this.samplePromise, this.averageReset].filter(
      (p): p is Promise<void> => Boolean(p),
    );
    if (pending.length > 0) {
      await Promise.allSettled(pending);
    }
    await Promise.all([
      this.runtimeProcessMetricsService.onDestroy(),
      this.runtimeMetricsCollectorService.onDestroy(),
      this.clusterTelemetryService.clearCurrentInstance(METRICS_TELEMETRY_NAMESPACE),
    ]);
  }

  async captureAppTelemetry(_sampledAt?: string) {
    const app =
      typeof this.runtimeMetricsCollectorService.snapshotAsync === 'function'
        ? await this.runtimeMetricsCollectorService.snapshotAsync()
        : this.runtimeMetricsCollectorService.snapshot();
    return { app };
  }

  async getClusterSnapshot() {
    this.markViewerActive();
    let cluster = await this.clusterTelemetryService.readCluster<RuntimeMetricsSnapshot>(
      METRICS_TELEMETRY_NAMESPACE,
      { ttlMs: CLUSTER_APP_TTL_MS },
    );
    if (cluster.instances.length === 0) {
      await this.emitSample({ force: true });
      cluster = await this.clusterTelemetryService.readCluster<RuntimeMetricsSnapshot>(
        METRICS_TELEMETRY_NAMESPACE,
        { ttlMs: CLUSTER_APP_TTL_MS },
      );
    }
    return {
      intervalMs: SAMPLE_INTERVAL_MS,
      instances: cluster.instances.map((item) => item.payload),
    };
  }

  async getSnapshot() {
    await this.averageReset;
    const executor = this.readExecutorMetrics();
    const processSample = this.runtimeProcessMetricsService.getProcessSample();
    const queues = await this.runtimeQueueMetricsService.getQueues();
    const websocket = this.dynamicWebSocketGateway.getConnectionStats();
    const db = this.runtimeDbMetricsService.getDbStats();
    const queueTotals = this.runtimeQueueMetricsService.getQueueTotals(queues);
    const dbTotals = this.runtimeDbMetricsService.getDbPoolTotals(db);

    await this.runtimeProcessMetricsService.pushAverageSample({
      rssMb: processSample.instance.rssMb,
      heapUsedMb: processSample.instance.heapUsedMb,
      heapTotalMb: processSample.instance.heapTotalMb,
      externalMb: processSample.instance.externalMb,
      eventLoopLagMs: processSample.instance.eventLoopLagMs,
      cpuRatio: processSample.instance.cpuRatio,
      executorActiveTasks: executor.pool.activeTasks,
      executorWaitingTasks: executor.pool.waitingTasks,
      executorP95TaskMs: executor.p95TaskMs,
      executorP99TaskMs: executor.p99TaskMs,
      executorP95QueueWaitMs: executor.p95QueueWaitMs ?? 0,
      executorP99QueueWaitMs: executor.p99QueueWaitMs ?? 0,
      executorRunnerRssMb: (executor.runnerRssBytes ?? 0) / 1024 / 1024,
      executorMaxHeapRatio: executor.maxHeapRatio,
      websocketConnections: websocket.total,
      queueDepth: queueTotals.depth,
      queueFailed: queueTotals.failed,
      dbUsed: dbTotals.used,
      dbAvailable: dbTotals.available,
      dbIdle: dbTotals.idle,
      dbPending: dbTotals.pending,
    });

    const sampledAt = new Date().toISOString();
    const appTelemetry = await this.captureAppTelemetry(sampledAt);

    return {
      kind: 'runtime-metrics',
      sampledAt,
      intervalMs: SAMPLE_INTERVAL_MS,
      averages: await this.runtimeProcessMetricsService.getAverages(),
      hardware: processSample.hardware,
      instance: processSample.instance,
      executor,
      queues,
      websocket,
      db,
      cluster: await this.runtimeDbMetricsService.getClusterStats(),
      health: this.evaluateHealth({
        instance: processSample.instance,
        executor,
        queues,
        db,
        app: appTelemetry.app,
      }),
      ...appTelemetry,
    };
  }

  async emitRedisOverview(): Promise<void> {
    const listeners = await this.dynamicWebSocketGateway.localNamespaceRoomSize(
      ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
      ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM,
    );
    if (listeners === 0) return;
    const overview = await this.redisAdminService.getOverview();
    this.dynamicWebSocketGateway.emitToLocalNamespaceRoom(
      ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
      ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM,
      '$system:redis:overview',
      overview,
    );
  }

  emitRedisKeyChanged(payload: any): void {
    this.dynamicWebSocketGateway.emitToNamespaceRoom(
      ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
      ENFYRA_ADMIN_ROOT_WEBSOCKET_ROOM,
      '$system:redis:key:changed',
      payload,
    );
  }

  private async emitSample(options?: { force?: boolean }): Promise<void> {
    if (this.sampling || this.destroyed) return;
    if (!options?.force) {
      const localViewers =
        typeof this.dynamicWebSocketGateway.localNamespaceRoomSize === 'function'
          ? await this.dynamicWebSocketGateway.localNamespaceRoomSize(
              ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
              ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM,
            )
          : 0;
      const now = Date.now();
      if (localViewers > 0) {
        this.viewerActiveUntil = Math.max(
          this.viewerActiveUntil,
          now + VIEWER_ACTIVE_TTL_MS,
        );
        if (
          this.redisPubSubService &&
          now - this.lastViewerBroadcastAt >= VIEWER_BROADCAST_INTERVAL_MS
        ) {
          this.lastViewerBroadcastAt = now;
          void this.redisPubSubService
            .publish(VIEWER_ACTIVE_CHANNEL, { at: now })
            .catch(() => {});
        }
      } else if (now >= this.viewerActiveUntil) {
        return;
      }
    }
    this.sampling = true;
    const task = (async () => {
      try {
        const snapshot = await this.getSnapshot();
        if (this.destroyed) return;
        await this.clusterTelemetryService.publish(
          METRICS_TELEMETRY_NAMESPACE,
          snapshot,
          { sampledAt: snapshot.sampledAt, ttlMs: CLUSTER_APP_TTL_MS },
        );
        if (this.destroyed) return;
        const now = Date.now();
        if (now - this.lastRedisSampleAt >= REDIS_SAMPLE_INTERVAL_MS) {
          this.lastRedisSampleAt = now;
          await this.emitRedisOverview();
        }
      } finally {
        this.runtimeProcessMetricsService.resetEventLoop();
        this.sampling = false;
        this.samplePromise = undefined;
      }
    })();
    this.samplePromise = task;
    await task;
  }

  private evaluateHealth(metrics: {
    instance: any;
    executor: any;
    queues: Record<string, any>;
    db: any;
    app?: any;
  }) {
    const overview = this.buildOverviewWarnings(metrics);
    const workers = this.buildWorkerWarnings(metrics);
    const flows = this.buildFlowWarnings(metrics);
    const database = this.buildDatabaseWarnings(metrics);
    const connections = this.buildConnectionWarnings(metrics);
    return {
      overview,
      workers,
      flows,
      database,
      connections,
    };
  }

  private buildOverviewWarnings(_metrics: { instance: any }) {
    return {
      severity: 'ok' as const,
      messages: [],
    };
  }

  private buildWorkerWarnings(metrics: { executor: any }) {
    const messages: string[] = [];
    const taskErrorTotal = metrics.executor.taskErrorTotal ?? 0;
    const taskTimeoutTotal = metrics.executor.taskTimeoutTotal ?? 0;
    const crashesTotal = metrics.executor.crashesTotal ?? 0;
    const scrubFailed = (metrics.executor.pool?.workers ?? []).some(
      (worker: any) => (worker.contextStats?.scrubFailed ?? 0) > 0,
    );
    if (taskErrorTotal > 0) {
      messages.push(`${taskErrorTotal} executor task error${taskErrorTotal > 1 ? 's' : ''}.`);
    }
    if (taskTimeoutTotal > 0) {
      messages.push(`${taskTimeoutTotal} executor timeout${taskTimeoutTotal > 1 ? 's' : ''}.`);
    }
    if (crashesTotal > 0) {
      messages.push(`${crashesTotal} executor worker crash${crashesTotal > 1 ? 'es' : ''}.`);
    }
    if (scrubFailed) {
      messages.push('Context scrub failure detected.');
    }
    return {
      severity: this.maxSeverity(
        taskTimeoutTotal > 0 || crashesTotal > 0 ? 'error' : taskErrorTotal > 0 ? 'warning' : 'ok',
        scrubFailed ? 'error' : 'ok',
      ),
      messages,
    };
  }

  private buildFlowWarnings(metrics: { queues: Record<string, any>; app?: any }) {
    const messages: string[] = [];
    const queue = metrics.queues.flow;
    const failedQueueJobs = queue?.failed ?? 0;
    const failedFlows =
      metrics.app?.flows?.failed ??
      (metrics.app?.flows?.rows ?? []).reduce(
        (sum: number, row: any) => sum + (row.failed ?? 0),
        0,
      );
    if (failedQueueJobs > 0) {
      messages.push(`Flow queue has ${failedQueueJobs} retained failed job${failedQueueJobs > 1 ? 's' : ''}.`);
    }
    if (failedFlows > 0) {
      messages.push(`${failedFlows} flow execution${failedFlows > 1 ? 's have' : ' has'} failed.`);
    }
    return {
      severity: this.maxSeverity(
        this.queueSeverity(queue),
        failedFlows > 0 ? 'error' : 'ok',
      ),
      messages,
    };
  }

  private buildDatabaseWarnings(metrics: { db: any; app?: any }) {
    const messages: string[] = [];
    const totalPoolAcquireTimeouts = metrics.app?.database?.totalPoolAcquireTimeouts ?? 0;
    const totalErrors = metrics.app?.database?.totalErrors ?? 0;
    if (totalPoolAcquireTimeouts > 0) {
      messages.push(`${totalPoolAcquireTimeouts} DB pool acquire timeout${totalPoolAcquireTimeouts > 1 ? 's' : ''}.`);
    }
    if (totalErrors > 0) {
      messages.push(`${totalErrors} DB query error${totalErrors > 1 ? 's' : ''}.`);
    }
    return {
      severity: this.maxSeverity(
        totalPoolAcquireTimeouts > 0 || totalErrors > 0 ? 'error' : 'ok',
      ),
      messages,
    };
  }

  private buildConnectionWarnings(metrics: { queues: Record<string, any> }) {
    const messages: string[] = [];
    const severities: Array<'ok' | 'warning' | 'error'> = [];
    for (const [name, queue] of this.connectionQueueEntries(metrics.queues)) {
      if (!queue) continue;
      const severity = this.queueSeverity(queue);
      severities.push(severity);
      if ((queue.failed ?? 0) > 0) {
        messages.push(`${name} queue has ${queue.failed} retained failed job${queue.failed > 1 ? 's' : ''}.`);
      }
    }
    return {
      severity: this.maxSeverity(...severities),
      messages,
    };
  }

  private queueSeverity(queue: any): 'ok' | 'warning' | 'error' {
    if (!queue) return 'ok';
    if ((queue.failed ?? 0) >= 100) return 'error';
    if ((queue.failed ?? 0) > 0) return 'warning';
    return 'ok';
  }

  private connectionQueueEntries(queues: Record<string, any>) {
    return Object.entries(queues).filter(([name]) =>
      name === 'websocket' || name.startsWith('websocket:'),
    );
  }

  private maxSeverity(...values: Array<'ok' | 'warning' | 'error'>): 'ok' | 'warning' | 'error' {
    if (values.includes('error')) return 'error';
    if (values.includes('warning')) return 'warning';
    return 'ok';
  }

}
