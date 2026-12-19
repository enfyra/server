import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { EventEmitter2 } from 'eventemitter2';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  isTypeScriptCompilerLoaded,
  setTypeScriptCompilerIdleUnloadMs,
  unloadTypeScriptCompiler,
  withTypeScript,
} from '../../src/shared/utils/typescript-compiler.util';
import { extractLiteralRequirePackages } from '../../src/shared/utils/script-code.util';
import { RouteCacheService } from '../../src/engines/cache/services/route-cache.service';
import { PackageCdnLoaderService } from '../../src/engines/cache/services/package-cdn-loader.service';
import { DatabaseConfigService } from '../../src/shared/services/database-config.service';
import { RuntimeMonitorService } from '../../src/modules/admin';
import { DynamicWebSocketGateway } from '../../src/modules/websocket/gateway/dynamic-websocket.gateway';
import { SqlPoolClusterCoordinatorService } from '../../src/engines/knex/services/sql-pool-cluster-coordinator.service';
import { FlowExecutionQueueService } from '../../src/modules/flow/queues/flow-execution-queue.service';
import { FlowQueueMaintenanceService } from '../../src/modules/flow/services/flow-queue-maintenance.service';
import {
  CACHE_EVENTS,
  CACHE_IDENTIFIERS,
} from '../../src/shared/utils/cache-events.constants';

describe('Wave 1 performance and resource optimizations', () => {
  afterEach(() => {
    setTypeScriptCompilerIdleUnloadMs(60_000);
    unloadTypeScriptCompiler();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('C1: unloads TypeScript compiler automatically after idle timeout', async () => {
    vi.useFakeTimers();
    setTypeScriptCompilerIdleUnloadMs(500);
    expect(isTypeScriptCompilerLoaded()).toBe(false);
    const version = withTypeScript((ts) => ts.version);
    expect(version).toBeTruthy();
    expect(isTypeScriptCompilerLoaded()).toBe(true);

    await vi.advanceTimersByTimeAsync(499);
    expect(isTypeScriptCompilerLoaded()).toBe(true);

    await vi.advanceTimersByTimeAsync(1);
    expect(isTypeScriptCompilerLoaded()).toBe(false);
  });

  it('C1: extracts literal require() packages without loading TypeScript', () => {
    unloadTypeScriptCompiler();
    const code = [
      "// require('comment-line')",
      "/* require('comment-block') */",
      "const s1 = \"require('in-double-string')\";",
      "const s2 = 'require(\"in-single-string\")';",
      "const t1 = `plain require('in-template') and ${require('inside-expr')}`;",
      "const r1 = /require('in-regex')/g;",
      "obj.require('member-call');",
      "obj?.require('optional-member');",
      "function require('decl') {}",
      "const a = require('undici');",
      'const b = require("lodash/get");',
      "const c = require(`dayjs`);",
      "const d = require('zod',);",
      "const e = require('bad' + 'dynamic');",
      "const f = require('a', 'b');",
      "const g = require('\\u0070\\u0061th');",
    ].join('\n');
    expect(extractLiteralRequirePackages(code)).toEqual([
      'inside-expr',
      'undici',
      'lodash/get',
      'dayjs',
      'zod',
      'path',
    ]);
    expect(isTypeScriptCompilerLoaded()).toBe(false);
  });

  it('C1: cache compilation unloads TypeScript after idle and runtime require scan keeps TS unloaded', async () => {
    vi.useFakeTimers();
    setTypeScriptCompilerIdleUnloadMs(500);
    DatabaseConfigService.overrideForTesting('postgres');
    unloadTypeScriptCompiler();

    const routeCache = Object.create(RouteCacheService.prototype) as {
      resolveScriptCode: (t: string, r: Record<string, unknown>) => string | null;
    };
    expect(
      routeCache.resolveScriptCode('enfyra_route_handler', {
        sourceCode: 'const x: number = 1; return x;',
        compiledCode: 'stale',
        scriptLanguage: 'typescript',
      }),
    ).toContain('const x = 1;');
    expect(isTypeScriptCompilerLoaded()).toBe(true);

    await vi.advanceTimersByTimeAsync(500);
    expect(isTypeScriptCompilerLoaded()).toBe(false);

    expect(extractLiteralRequirePackages("const u = require('undici'); return u;")).toEqual(['undici']);
    expect(isTypeScriptCompilerLoaded()).toBe(false);
  });

  it('C2: DynamicWebSocketGateway reuses shared Redis pub client and does not disconnect it on destroy', async () => {
    const sharedRedis = {
      status: 'ready',
      setMaxListeners: vi.fn(),
      disconnect: vi.fn(),
      duplicate: vi.fn(() => ({
        status: 'ready',
        setMaxListeners: vi.fn(),
        disconnect: vi.fn(),
        connect: vi.fn().mockResolvedValue(undefined),
        on: vi.fn(),
        psubscribe: vi.fn().mockResolvedValue(undefined),
        subscribe: vi.fn().mockResolvedValue(undefined),
      })),
    };
    const gw = new DynamicWebSocketGateway({
      runtimeRegistryService: {} as never,
      builtInSocketRegistry: {} as never,
      envService: { get: vi.fn().mockReturnValue('') } as never,
      queryBuilderService: {} as never,
      redisAdminService: {} as never,
      lazyRef: {} as never,
      redis: sharedRedis as never,
    });
    const fakeServer = { adapter: vi.fn(), close: vi.fn() };
    gw.server = fakeServer as never;
    await (gw as unknown as { setupRedisAdapter: (s: unknown) => Promise<void> }).setupRedisAdapter(fakeServer);
    expect(sharedRedis.duplicate).toHaveBeenCalledOnce();
    const subClient = sharedRedis.duplicate.mock.results[0]?.value as { disconnect: ReturnType<typeof vi.fn> };

    await gw.onDestroy();
    expect(sharedRedis.disconnect).not.toHaveBeenCalled();
    expect(subClient.disconnect).toHaveBeenCalledOnce();
  });

  it('C3: RuntimeMonitorService skips idle samples, wakes on viewer/pubsub, and force-publishes empty cluster snapshot', async () => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
    let listeners = 0;
    let pubsubHandler: ((ch: string, msg: string) => void) | undefined;
    const publishTelemetry = vi.fn().mockResolvedValue(undefined);
    const readCluster = vi
      .fn()
      .mockResolvedValueOnce({ ttlMs: 10000, instances: [] })
      .mockResolvedValueOnce({
        ttlMs: 10000,
        instances: [{ instanceId: 'a', payload: { ok: true } }],
      });
    const redisPubSubService = {
      publish: vi.fn().mockResolvedValue(undefined),
      subscribeWithHandler: vi.fn((_ch: string, handler: (ch: string, msg: string) => void) => {
        pubsubHandler = handler;
        return true;
      }),
      unsubscribeHandler: vi.fn(),
    };
    const service = new RuntimeMonitorService({
      dynamicWebSocketGateway: {
        localNamespaceRoomSize: vi.fn(async () => listeners),
        emitToLocalNamespaceRoom: vi.fn(),
      } as never,
      isolatedExecutorService: { getMetrics: vi.fn() } as never,
      runtimeMetricsCollectorService: {
        snapshot: vi.fn().mockReturnValue({}),
        onDestroy: vi.fn().mockResolvedValue(undefined),
      } as never,
      clusterTelemetryService: {
        publish: publishTelemetry,
        readCluster,
        clearCurrentInstance: vi.fn().mockResolvedValue(undefined),
      } as never,
      runtimeProcessMetricsService: {
        enable: vi.fn(),
        resetAverages: vi.fn().mockResolvedValue(undefined),
        resetEventLoop: vi.fn(),
        onDestroy: vi.fn().mockResolvedValue(undefined),
      } as never,
      runtimeQueueMetricsService: {} as never,
      runtimeDbMetricsService: {} as never,
      redisAdminService: { getOverview: vi.fn().mockResolvedValue({}) } as never,
      redisPubSubService: redisPubSubService as never,
    });
    const getSnapshot = vi.spyOn(service, 'getSnapshot').mockResolvedValue({ sampledAt: 'now' } as never);

    try {
      service.start();
      await vi.advanceTimersByTimeAsync(6000);
      expect(getSnapshot).not.toHaveBeenCalled();
      expect(publishTelemetry).not.toHaveBeenCalled();

      const snap = await service.getClusterSnapshot();
      expect(snap.instances).toEqual([{ ok: true }]);
      expect(getSnapshot).toHaveBeenCalledOnce();
      expect(publishTelemetry).toHaveBeenCalledOnce();

      await vi.advanceTimersByTimeAsync(31_000);
      getSnapshot.mockClear();
      publishTelemetry.mockClear();

      pubsubHandler?.('runtime-monitor:viewer-active:node', '{}');
      await vi.advanceTimersByTimeAsync(0);
      expect(getSnapshot).toHaveBeenCalledOnce();
      expect(publishTelemetry).toHaveBeenCalledOnce();
    } finally {
      await service.onDestroy();
      expect(redisPubSubService.unsubscribeHandler).toHaveBeenCalledOnce();
    }
  });

  it('C3: SqlPoolClusterCoordinatorService pipelines Redis reads and caches stats for 5s', async () => {
    vi.useFakeTimers();
    vi.setSystemTime(1_000);
    const exec = vi.fn().mockResolvedValue([
      [null, 0],
      [null, 1],
      [null, ['node:1', '1000', 'node:2', '1000']],
    ]);
    const pipelineObj = {
      zremrangebyscore: vi.fn(),
      pexpire: vi.fn(),
      zrange: vi.fn(),
      exec,
    };
    const redis = {
      pipeline: vi.fn(() => pipelineObj),
    };
    const coordinator = new SqlPoolClusterCoordinatorService({
      redis: redis as never,
      databaseConfigService: {
        isMongoDb: () => false,
        isPostgres: () => true,
      } as never,
      envService: { get: (k: string) => (k === 'NODE_NAME' ? 'node' : '') } as never,
      instanceService: { getInstanceId: () => '1' } as never,
      knexService: {} as never,
      eventEmitter: new EventEmitter2(),
    });
    (coordinator as unknown as { redis: unknown }).redis = redis;

    const first = await coordinator.getClusterStats();
    const second = await coordinator.getClusterStats();
    expect(first.currentAppActiveCount).toBe(2);
    expect(second.currentAppActiveCount).toBe(2);
    expect(redis.pipeline).toHaveBeenCalledOnce();
    expect(exec).toHaveBeenCalledOnce();

    vi.setSystemTime(6_100);
    await coordinator.getClusterStats();
    expect(redis.pipeline).toHaveBeenCalledTimes(2);
  });

  it('C7: FlowExecutionQueueService pauses idle tuning and throttles cleanupOldExecutions', async () => {
    const getJobCounts = vi.fn().mockResolvedValue({ waiting: 0, active: 0, delayed: 0 });
    const flowService = Object.create(FlowExecutionQueueService.prototype) as {
      worker: unknown;
      tuning: { mode: 'adaptive'; initial: number; min: number; max: number; intervalMs: number; maxEventLoopLagMs: number };
      currentConcurrency: number;
      idleTuneTicks: number;
      tuneInterval?: NodeJS.Timeout;
      flowQueue: { getJobCounts: typeof getJobCounts };
      flowWorkerEventLoopDelay: { enable: () => void; disable: () => void; mean: number; reset: () => void };
      lastCleanupAt: Map<string, number>;
      queryBuilderService: { find: ReturnType<typeof vi.fn> };
      logger: { warn: ReturnType<typeof vi.fn> };
      ensureAdaptiveTuningRunning: () => void;
      tuneWorkerConcurrency: () => Promise<void>;
      cleanupOldExecutions: (flow: { id: number; name: string; maxExecutions: number }) => Promise<void>;
    };
    const disable = vi.fn();
    const enable = vi.fn();
    flowService.worker = {};
    flowService.tuning = {
      mode: 'adaptive',
      initial: 2,
      min: 2,
      max: 6,
      intervalMs: 2000,
      maxEventLoopLagMs: 50,
    };
    flowService.currentConcurrency = 2;
    flowService.idleTuneTicks = 0;
    flowService.flowQueue = { getJobCounts };
    flowService.flowWorkerEventLoopDelay = { enable, disable, mean: 0, reset: vi.fn() };
    flowService.lastCleanupAt = new Map();
    flowService.queryBuilderService = { find: vi.fn().mockResolvedValue({ meta: { filterCount: 0 } }) };
    flowService.logger = { warn: vi.fn() };

    flowService.ensureAdaptiveTuningRunning();
    expect(enable).toHaveBeenCalledOnce();
    expect(flowService.tuneInterval).toBeDefined();

    await flowService.tuneWorkerConcurrency();
    expect(disable).toHaveBeenCalledOnce();
    expect(flowService.tuneInterval).toBeUndefined();

    await flowService.cleanupOldExecutions({ id: 7, name: 'f7', maxExecutions: 100 });
    await flowService.cleanupOldExecutions({ id: 7, name: 'f7', maxExecutions: 100 });
    expect(flowService.queryBuilderService.find).toHaveBeenCalledOnce();
  });

  it('C7: FlowQueueMaintenanceService skips orphan cleanup when distributed lock is held', async () => {
    const find = vi.fn().mockResolvedValue({ data: [] });
    const acquire = vi.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(true);
    const release = vi.fn().mockResolvedValue(undefined);
    const svc = new FlowQueueMaintenanceService({
      flowQueue: { getJobs: vi.fn().mockResolvedValue([]) } as never,
      queryBuilderService: { find } as never,
      eventEmitter: new EventEmitter2(),
      cacheService: { acquire, release } as never,
    });

    await svc.removeOrphanFlowJobs();
    expect(find).not.toHaveBeenCalled();

    await svc.removeOrphanFlowJobs();
    expect(find).toHaveBeenCalledOnce();
    expect(release).toHaveBeenCalledOnce();
  });

  it('C8: PackageCdnLoaderService caches getPackageSources scans for 5s and invalidates on package activation', () => {
    const cacheDir = path.join(os.tmpdir(), 'enfyra-pkg-cache');
    fs.mkdirSync(cacheDir, { recursive: true });
    const pkgName = `wave1_test_pkg_${Date.now()}`;
    const pkgDirV1 = path.join(cacheDir, `${pkgName}@1.0.0`);
    const pkgDirV2 = path.join(cacheDir, `${pkgName}@2.0.0`);
    fs.mkdirSync(pkgDirV1, { recursive: true });
    fs.writeFileSync(path.join(pkgDirV1, 'main.mjs'), 'export default 1;\n');
    fs.writeFileSync(
      path.join(pkgDirV1, 'manifest.json'),
      JSON.stringify({ name: pkgName, version: '1.0.0' }),
    );
    const emitter = new EventEmitter2();
    const loader = new PackageCdnLoaderService({ eventEmitter: emitter });
    try {
      const first = loader.getPackageSources([pkgName]);
      expect(first).toHaveLength(1);
      expect(first[0]?.version).toBe('1.0.0');

      fs.mkdirSync(pkgDirV2, { recursive: true });
      fs.writeFileSync(path.join(pkgDirV2, 'main.mjs'), 'export default 2;\n');
      fs.writeFileSync(
        path.join(pkgDirV2, 'manifest.json'),
        JSON.stringify({ name: pkgName, version: '2.0.0' }),
      );
      const futureTime = new Date(Date.now() + 5000);
      fs.utimesSync(path.join(pkgDirV2, 'main.mjs'), futureTime, futureTime);

      const cached = loader.getPackageSources([pkgName]);
      expect(cached[0]?.version).toBe('1.0.0');

      emitter.emit(CACHE_EVENTS.RUNTIME_CACHE_ACTIVATED, {
        cacheIdentifier: CACHE_IDENTIFIERS.PACKAGE,
      });
      const refreshed = loader.getPackageSources([pkgName]);
      expect(refreshed[0]?.version).toBe('2.0.0');
    } finally {
      loader.onDestroy();
      fs.rmSync(pkgDirV1, { recursive: true, force: true });
      fs.rmSync(pkgDirV2, { recursive: true, force: true });
    }
  });
});
