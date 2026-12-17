import { AsyncLocalStorage } from 'async_hooks';
import type { Redis } from 'ioredis';
import type {
  QueryMetricContext,
  RuntimeCacheReloadMetric,
  RuntimeFlowMetric,
  RuntimeQueryMetric,
  RuntimeRouteMetric,
} from '../types/runtime-metrics.types';
import { EnvService } from './env.service';
import { InstanceService } from './instance.service';

const MAX_LATENCIES = 256;
const MAX_RECENT = 20;
const SLOW_QUERY_MS = 500;
const CACHE_RELOAD_TTL_MS = 60 * 60 * 1000;

function pushLatency(target: number[], value: number) {
  target.push(value);
  if (target.length > MAX_LATENCIES) {
    target.splice(0, target.length - MAX_LATENCIES);
  }
}

function percentileFromSorted(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const index = Math.min(
    sorted.length - 1,
    Math.ceil((p / 100) * sorted.length) - 1,
  );
  return sorted[Math.max(0, index)] ?? 0;
}

function percentile(values: number[], p: number) {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  return percentileFromSorted(sorted, p);
}

function isPoolAcquireTimeout(error: unknown) {
  if (!error) return false;
  const message = error instanceof Error ? error.message : String(error);
  return /timeout acquiring a connection|acquire.*timeout|pool.*timeout/i.test(
    message,
  );
}

class RuntimeMetricsRedisStore {
  private writeChain: Promise<void> = Promise.resolve();

  constructor(
    private readonly redis: Redis,
    private readonly cacheReloadsKey: string,
  ) {}

  pushCacheReload(record: RuntimeCacheReloadMetric): void {
    this.enqueue(() =>
      this.redisTransaction()
        .lpush(this.cacheReloadsKey, JSON.stringify(record))
        .ltrim(this.cacheReloadsKey, 0, MAX_RECENT - 1)
        .pexpire(this.cacheReloadsKey, CACHE_RELOAD_TTL_MS)
        .exec()
        .then(() => undefined),
    );
  }

  async readCacheReloads(): Promise<RuntimeCacheReloadMetric[]> {
    await this.writeChain;
    return this.parseRows(
      await this.redis.lrange(this.cacheReloadsKey, 0, MAX_RECENT - 1),
    );
  }

  private enqueue(operation: () => Promise<void>): void {
    this.writeChain = this.writeChain.then(operation).catch(() => {});
  }

  private redisTransaction(): ReturnType<Redis['pipeline']> {
    const redis = this.redis as Redis & {
      multi?: () => ReturnType<Redis['pipeline']>;
    };
    return typeof redis.multi === 'function'
      ? redis.multi()
      : this.redis.pipeline();
  }

  private parseRows<T>(values: string[]): T[] {
    return values
      .map((value) => {
        try {
          return JSON.parse(value) as T;
        } catch {
          return null;
        }
      })
      .filter(Boolean) as T[];
  }
}

export class RuntimeMetricsCollectorService {
  private static readonly MAX_REQUEST_METRIC_KEYS = 2000;
  private readonly queryContext = new AsyncLocalStorage<QueryMetricContext>();
  private readonly redisStore?: RuntimeMetricsRedisStore;
  private readonly instanceId: string | undefined;
  private readonly requests = new Map<string, RuntimeRouteMetric>();
  private readonly queries = new Map<string, RuntimeQueryMetric>();
  private readonly flows = new Map<string, RuntimeFlowMetric>();
  private recentCacheReloads: RuntimeCacheReloadMetric[] = [];
  private startedAt = Date.now();

  constructor(
    deps: {
      redis?: Redis;
      envService?: EnvService;
      instanceService?: InstanceService;
    } = {},
  ) {
    this.instanceId = deps.instanceService?.getInstanceId();
    const nodeName = deps.envService?.get('NODE_NAME') || 'enfyra';
    if (deps.redis) {
      this.redisStore = new RuntimeMetricsRedisStore(
        deps.redis,
        `${nodeName}:runtime-monitor:cache-reloads`,
      );
    }
  }

  async onDestroy(): Promise<void> {}

  async flushPendingToRedis(): Promise<void> {}

  recordRequest(input: {
    method: string;
    route: string;
    statusCode: number;
    durationMs: number;
  }) {
    let route = input.route;
    let key = `${input.method}:${route}`;
    if (
      !this.requests.has(key) &&
      this.requests.size >= RuntimeMetricsCollectorService.MAX_REQUEST_METRIC_KEYS
    ) {
      route = '__other__';
      key = `${input.method}:${route}`;
    }
    const current = this.requests.get(key) ?? {
      method: input.method,
      route,
      count: 0,
      status2xx: 0,
      status3xx: 0,
      status4xx: 0,
      status5xx: 0,
      totalMs: 0,
      latencies: [],
    };
    this.applyRequestMetric(current, input);
    this.requests.set(key, current);
  }

  recordQuery(input: {
    context?: QueryMetricContext;
    op: string;
    table?: string;
    durationMs: number;
    error?: unknown;
  }) {
    const context = input.context ?? this.getQueryContext();
    const table = input.table || 'unknown';
    const key = `${context}:${input.op}:${table}`;
    const current = this.queries.get(key) ?? {
      context,
      op: input.op,
      table,
      count: 0,
      errors: 0,
      poolAcquireTimeouts: 0,
      slow: 0,
      totalMs: 0,
      latencies: [],
    };
    this.applyQueryMetric(current, input);
    this.queries.set(key, current);
  }

  async trackQuery<T>(
    input: { op: string; table?: string; context?: QueryMetricContext },
    callback: () => Promise<T>,
  ): Promise<T> {
    const startedAt = performance.now();
    try {
      const result = await callback();
      this.recordQuery({
        ...input,
        durationMs: performance.now() - startedAt,
      });
      return result;
    } catch (error) {
      this.recordQuery({
        ...input,
        durationMs: performance.now() - startedAt,
        error,
      });
      throw error;
    }
  }

  runWithQueryContext<T>(
    context: QueryMetricContext,
    callback: () => Promise<T>,
  ): Promise<T> {
    return this.queryContext.run(context, callback);
  }

  getQueryContext(): QueryMetricContext {
    return this.queryContext.getStore() ?? 'runtime';
  }

  recordCacheReload(metric: RuntimeCacheReloadMetric) {
    const instanceId = metric.instanceId ?? this.instanceId;
    const record: RuntimeCacheReloadMetric = {
      ...metric,
      ...(instanceId !== undefined ? { instanceId } : {}),
    };
    if (this.redisStore) {
      this.redisStore.pushCacheReload(record);
      return;
    }

    this.recentCacheReloads.unshift(record);
    if (this.recentCacheReloads.length > MAX_RECENT) {
      this.recentCacheReloads = this.recentCacheReloads.slice(0, MAX_RECENT);
    }
  }

  async getRecentCacheReloads(): Promise<RuntimeCacheReloadMetric[]> {
    return this.redisStore
      ? await this.redisStore.readCacheReloads()
      : this.recentCacheReloads;
  }

  startFlow(flowId: string | number, flowName: string) {
    const metric = this.getFlowMetric(flowId, flowName);
    metric.running++;
  }

  completeFlow(input: {
    flowId: string | number;
    flowName: string;
    durationMs: number;
    status: 'completed' | 'failed';
  }) {
    const metric = this.getFlowMetric(input.flowId, input.flowName);
    this.applyFlowCompletion(metric, input);
  }

  recordFlowStep(input: {
    flowId: string | number;
    flowName: string;
    stepKey: string;
    durationMs: number;
    failed?: boolean;
  }) {
    const metric = this.getFlowMetric(input.flowId, input.flowName);
    this.applyFlowStep(metric, input);
  }

  snapshot() {
    return this.buildSnapshot(
      [...this.requests.values()],
      [...this.queries.values()],
      [...this.flows.values()],
      this.recentCacheReloads,
    );
  }

  async snapshotAsync() {
    return this.buildSnapshot(
      [...this.requests.values()],
      [...this.queries.values()],
      [...this.flows.values()],
      await this.getRecentCacheReloads(),
    );
  }

  private buildSnapshot(
    requests: RuntimeRouteMetric[],
    queries: RuntimeQueryMetric[],
    flows: RuntimeFlowMetric[],
    recentCacheReloads: RuntimeCacheReloadMetric[],
  ) {
    const uptimeSec = Math.max(1, (Date.now() - this.startedAt) / 1000);
    const requestRoutes = requests
      .map((item) => {
        const sorted =
          item.latencies.length > 0
            ? [...item.latencies].sort((a, b) => a - b)
            : [];
        return {
          method: item.method,
          route: item.route,
          count: item.count,
          rps: item.count / uptimeSec,
          avgMs: item.totalMs / item.count,
          p50Ms: percentileFromSorted(sorted, 50),
          p95Ms: percentileFromSorted(sorted, 95),
          p99Ms: percentileFromSorted(sorted, 99),
          status2xx: item.status2xx,
          status3xx: item.status3xx,
          status4xx: item.status4xx,
          status5xx: item.status5xx,
        };
      })
      .sort((a, b) => b.count - a.count)
      .slice(0, 20);

    const queryRows = queries
      .map((item) => {
        const sorted =
          item.latencies.length > 0
            ? [...item.latencies].sort((a, b) => a - b)
            : [];
        return {
          op: item.op,
          table: item.table,
          context: item.context,
          count: item.count,
          errors: item.errors,
          poolAcquireTimeouts: item.poolAcquireTimeouts,
          slow: item.slow,
          avgMs: item.totalMs / item.count,
          p95Ms: percentileFromSorted(sorted, 95),
          p99Ms: percentileFromSorted(sorted, 99),
        };
      })
      .sort((a, b) => b.p95Ms - a.p95Ms)
      .slice(0, 20);

    const flowRows = flows
      .map((item) => ({
        flowId: item.flowId,
        flowName: item.flowName,
        running: item.running,
        completed: item.completed,
        failed: item.failed,
        avgMs:
          item.completed + item.failed > 0
            ? item.totalMs / (item.completed + item.failed)
            : 0,
        p95Ms: percentile(item.latencies, 95),
        failedSteps: Object.entries(item.failedSteps)
          .map(([step, count]) => ({ step, count }))
          .sort((a, b) => b.count - a.count)
          .slice(0, 5),
        slowSteps: Object.entries(item.stepLatencies)
          .map(([step, latencies]) => ({
            step,
            p95Ms: percentile(latencies, 95),
          }))
          .sort((a, b) => b.p95Ms - a.p95Ms)
          .slice(0, 5),
      }))
      .sort(
        (a, b) =>
          b.running - a.running || b.failed - a.failed || b.p95Ms - a.p95Ms,
      )
      .slice(0, 20);

    const totalRequests = requests.reduce((sum, item) => sum + item.count, 0);
    return {
      requests: {
        total: totalRequests,
        rps: totalRequests / uptimeSec,
        routes: requestRoutes,
      },
      cache: {
        recent: recentCacheReloads,
      },
      database: {
        slowQueryThresholdMs: SLOW_QUERY_MS,
        queries: queryRows,
        totalErrors: queries.reduce((sum, item) => sum + item.errors, 0),
        totalPoolAcquireTimeouts: queries.reduce(
          (sum, item) => sum + item.poolAcquireTimeouts,
          0,
        ),
        totalSlow: queries.reduce((sum, item) => sum + item.slow, 0),
      },
      flows: {
        rows: flowRows,
        running: flows.reduce((sum, item) => sum + item.running, 0),
        completed: flows.reduce((sum, item) => sum + item.completed, 0),
        failed: flows.reduce((sum, item) => sum + item.failed, 0),
      },
    };
  }

  private getFlowMetric(
    flowId: string | number,
    flowName: string,
  ): RuntimeFlowMetric {
    const key = String(flowId);
    const current =
      this.flows.get(key) ?? this.createFlowMetric(flowId, flowName);
    this.flows.set(key, current);
    return current;
  }

  private createFlowMetric(
    flowId: string | number,
    flowName: string,
  ): RuntimeFlowMetric {
    return {
      flowId,
      flowName,
      running: 0,
      completed: 0,
      failed: 0,
      totalMs: 0,
      latencies: [],
      failedSteps: Object.create(null),
      stepLatencies: Object.create(null),
    };
  }

  private applyRequestMetric(
    current: RuntimeRouteMetric,
    input: {
      method: string;
      route: string;
      statusCode: number;
      durationMs: number;
    },
  ): void {
    current.count++;
    current.totalMs += input.durationMs;
    pushLatency(current.latencies, input.durationMs);
    if (input.statusCode >= 500) current.status5xx++;
    else if (input.statusCode >= 400) current.status4xx++;
    else if (input.statusCode >= 300) current.status3xx++;
    else current.status2xx++;
  }

  private applyQueryMetric(
    current: RuntimeQueryMetric,
    input: {
      context?: QueryMetricContext;
      op: string;
      table?: string;
      durationMs: number;
      error?: unknown;
    },
  ): void {
    current.count++;
    current.totalMs += input.durationMs;
    if (input.error) current.errors++;
    if (isPoolAcquireTimeout(input.error)) current.poolAcquireTimeouts++;
    if (input.durationMs >= SLOW_QUERY_MS) current.slow++;
    pushLatency(current.latencies, input.durationMs);
  }

  private applyFlowCompletion(
    metric: RuntimeFlowMetric,
    input: {
      flowId: string | number;
      flowName: string;
      durationMs: number;
      status: 'completed' | 'failed';
    },
  ): void {
    metric.running = Math.max(0, metric.running - 1);
    if (input.status === 'completed') metric.completed++;
    else metric.failed++;
    metric.totalMs += input.durationMs;
    pushLatency(metric.latencies, input.durationMs);
  }

  private applyFlowStep(
    metric: RuntimeFlowMetric,
    input: {
      flowId: string | number;
      flowName: string;
      stepKey: string;
      durationMs: number;
      failed?: boolean;
    },
  ): void {
    let latencies = Object.prototype.hasOwnProperty.call(
      metric.stepLatencies,
      input.stepKey,
    )
      ? metric.stepLatencies[input.stepKey]
      : undefined;
    if (!Array.isArray(latencies)) {
      latencies = [];
      if (Object.getPrototypeOf(metric.stepLatencies) !== null) {
        Object.defineProperty(metric.stepLatencies, input.stepKey, {
          value: latencies,
          enumerable: true,
          writable: true,
          configurable: true,
        });
      } else {
        metric.stepLatencies[input.stepKey] = latencies;
      }
    }
    pushLatency(latencies, input.durationMs);
    if (input.failed) {
      const prev = Object.prototype.hasOwnProperty.call(
        metric.failedSteps,
        input.stepKey,
      )
        ? (metric.failedSteps[input.stepKey] ?? 0)
        : 0;
      const next = prev + 1;
      if (Object.getPrototypeOf(metric.failedSteps) !== null) {
        Object.defineProperty(metric.failedSteps, input.stepKey, {
          value: next,
          enumerable: true,
          writable: true,
          configurable: true,
        });
      } else {
        metric.failedSteps[input.stepKey] = next;
      }
    }
  }
}
