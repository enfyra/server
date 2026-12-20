import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { GraphQLObjectType, GraphQLSchema, GraphQLString, graphql } from 'graphql';
import { RedisCacheService } from '../../src/engines/cache/services/redis-cache.service';
import type { RedisCachePolicy } from '../../src/engines/cache/types/redis-cache-policy.types';
import { RuntimeNamespaceLifecycleService } from '../../src/engines/cache/services/runtime-namespace-lifecycle.service';
import { RuntimeLogWriterService } from '../../src/modules/admin/services/runtime-log-writer.service';
import { RuntimeMonitorService } from '../../src/modules/admin/services/runtime-monitor.service';
import { RedisAdminService } from '../../src/modules/admin/services/redis-admin.service';
import { RuntimeMetricsCollectorService } from '../../src/shared/services/runtime-metrics-collector.service';
import { GraphQLJSON } from '../../src/modules/graphql/utils/generate-type-defs';
import { GraphqlService } from '../../src/modules/graphql/services/graphql.service';
import {
  acknowledgeRuntimeLog,
  peekRuntimeLogs,
  recordSystemError,
} from '../../src/shared/runtime-log-buffer';
import { CACHE_EVENTS } from '../../src/shared/utils/cache-events.constants';

const USER_POLICY: RedisCachePolicy = {
  keyPrefix: 'user_cache:',
  clearAllMode: 'prefix',
  quota: { limitBytes: 1024 * 1024, maxValueBytes: 64 * 1024 },
};

function clearBufferedLogs(): void {
  for (const item of peekRuntimeLogs(5000)) {
    acknowledgeRuntimeLog(item.record.eventId);
  }
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('Wave 3C regressions (S2#2, S2#3, S2#7, S2#8, S2#9, S2#10, S5#6, S5#9)', () => {
  describe('S2#2 & S2#10: quota metadata registration, TTL preservation, and WRONGTYPE fix', () => {
    it('QUOTA_SET_LUA registers meta keys and keeps max(ttl, keyTtl, existing pttl)', async () => {
      const evalMock = vi.fn().mockResolvedValue(42);
      const unregisterManagedKeys = vi.fn().mockResolvedValue(undefined);
      const redis = {
        eval: evalMock,
        evalsha: vi.fn().mockRejectedValue(new Error('NOSCRIPT')),
        scan: vi.fn().mockResolvedValue(['0', []]),
        del: vi.fn().mockResolvedValue(3),
      };
      const service = new RedisCacheService({
        redis: redis as any,
        envService: { get: () => 'app-a' } as any,
        runtimeNamespaceLifecycleService: {
          getKeyTtlMs: () => 5000,
          getManagedKeyRegistryKey: () =>
            'app-a:runtime_lifecycle:managed_cache_keys',
          unregisterManagedKeys,
        } as any,
        policy: USER_POLICY,
      });

      await service.set('profile', { ok: true }, 60_000);

      const [script, numKeys] = evalMock.mock.calls[0]!;
      expect(numKeys).toBe(5);
      expect(script).toContain('redis.call("hset", KEYS[5], lruKey, "1")');
      expect(script).toContain('redis.call("hset", KEYS[5], sizesKey, "1")');
      expect(script).toContain('redis.call("hset", KEYS[5], totalKey, "1")');
      expect(script).toContain(
        'math.max(ttlMs, keyTtlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))',
      );

      await service.clearAll();
      expect(unregisterManagedKeys).toHaveBeenCalledWith([
        'app-a:user_cache_meta:lru',
        'app-a:user_cache_meta:sizes',
        'app-a:user_cache_meta:total_bytes',
      ]);
    });

    it('QUOTA_TRACK_AND_EVICT_LUA passes registry at KEYS[4], maxEntryTtlMs at ARGV[7], and drops O(N) zero-byte HVALS check', async () => {
      const evalMock = vi.fn().mockResolvedValue(1);
      const redis = {
        eval: evalMock,
        evalsha: vi.fn().mockRejectedValue(new Error('NOSCRIPT')),
      };
      const service = new RedisCacheService({
        redis: redis as any,
        envService: { get: () => 'app-a' } as any,
        runtimeNamespaceLifecycleService: {
          getKeyTtlMs: () => 5000,
          getManagedKeyRegistryKey: () =>
            'app-a:runtime_lifecycle:managed_cache_keys',
          unregisterManagedKeys: vi.fn().mockResolvedValue(undefined),
        } as any,
        policy: USER_POLICY,
      });

      await service.setManyIfKeyAbsent('guard', [
        { key: 'k1', value: 'v1', ttlMs: 30_000 },
        { key: 'k2', value: 'v2', ttlMs: 90_000 },
      ]);
      expect(evalMock).toHaveBeenCalledTimes(2);
      const trackCall = evalMock.mock.calls[1]!;
      const [trackScript, trackNumKeys, k1, k2, k3, k4, k5, k6] = trackCall;
      expect(trackNumKeys).toBe(6);
      expect([k1, k2, k3, k4, k5, k6]).toEqual([
        'app-a:user_cache_meta:lru',
        'app-a:user_cache_meta:sizes',
        'app-a:user_cache_meta:total_bytes',
        'app-a:runtime_lifecycle:managed_cache_keys',
        'app-a:user_cache:k1',
        'app-a:user_cache:k2',
      ]);
      const argStart = 2 + Number(trackNumKeys);
      expect(trackCall[argStart + 5]).toBe(1);
      expect(trackCall[argStart + 6]).toBe(90_000);
      expect(trackScript).not.toContain('if KEYS[5] then redis.call("hdel", KEYS[5]');
      expect(trackScript).not.toContain('redis.call("hlen", sizesKey) > writtenCount');

      evalMock.mockClear();
      await service.compareAndSet('cas', 'old', 'new', 45_000);
      const casTrackCall = evalMock.mock.calls[1]!;
      const casArgStart = 2 + Number(casTrackCall[1]);
      expect(casTrackCall[casArgStart + 6]).toBe(45_000);
    });
  });

  describe('S2#3: RuntimeLogWriterService mid-flight fatal drain & poison-row isolation', () => {
    beforeEach(clearBufferedLogs);

    it('re-drains a fatal log enqueued while a small flush batch is in flight', async () => {
      recordSystemError('first_small');
      let resolveFirstInsert!: () => void;
      const insertedMessages: string[] = [];
      const insert = vi.fn((payload: any) => {
        const rows = Array.isArray(payload) ? payload : [payload];
        for (const r of rows) insertedMessages.push(r.message);
        const timeout =
          insertedMessages.length === 1
            ? vi.fn(
                () =>
                  new Promise<void>((resolve) => {
                    resolveFirstInsert = resolve;
                  }),
              )
            : vi.fn().mockResolvedValue([]);
        return { onConflict: vi.fn(() => ({ ignore: vi.fn(() => ({ timeout })) })) };
      });
      const knex = vi.fn(() => ({ insert }));
      const writer = new RuntimeLogWriterService({
        databaseConfigService: { isMongoDb: () => false },
        knexService: { getUnscopedWriteKnex: () => knex },
        mongoService: {},
        instanceService: { getInstanceId: () => 'inst-1' },
      } as any);
      (writer as any).lastCleanup = Date.now();

      const firstFlush = writer.flush();
      await new Promise((r) => setTimeout(r, 10));
      recordSystemError('fatal_shutdown', { fatal: true });
      const secondFlush = writer.flush();
      resolveFirstInsert();
      await Promise.all([firstFlush, secondFlush]);

      expect(insertedMessages).toEqual(['first_small', 'fatal_shutdown']);
      expect(peekRuntimeLogs()).toHaveLength(0);
    });

    it('isolates valid SQL rows around a poison row and drops the poison row after 3 validation failures', async () => {
      vi.spyOn(process.stderr, 'write').mockImplementation(() => true);
      recordSystemError('poison_row');
      recordSystemError('good_row_1');
      recordSystemError('good_row_2');
      const poisonId = peekRuntimeLogs()[0]!.record.eventId;
      const persisted: string[] = [];

      const insert = vi.fn((payload: any) => {
        const rows = Array.isArray(payload) ? payload : [payload];
        const timeout = vi.fn(async () => {
          if (rows.some((r) => r.message === 'poison_row')) {
            throw Object.assign(new Error('value too long'), { code: '22001' });
          }
          for (const r of rows) persisted.push(r.message);
          return [];
        });
        return { onConflict: vi.fn(() => ({ ignore: vi.fn(() => ({ timeout })) })) };
      });
      const knex = vi.fn(() => ({ insert }));
      const writer = new RuntimeLogWriterService({
        databaseConfigService: { isMongoDb: () => false },
        knexService: { getUnscopedWriteKnex: () => knex },
        mongoService: {},
        instanceService: { getInstanceId: () => 'inst-1' },
      } as any);
      (writer as any).lastCleanup = Date.now();

      await writer.flush();
      expect(persisted).toEqual(['good_row_1', 'good_row_2']);
      expect(peekRuntimeLogs().map((x) => x.record.eventId)).toEqual([poisonId]);

      await writer.flush();
      expect(peekRuntimeLogs()).toHaveLength(1);

      await writer.flush();
      expect(peekRuntimeLogs()).toHaveLength(0);
    });
  });

  describe('S2#7: lifecycle init/onDestroy race & monitor shutdown fencing', () => {
    it('RuntimeNamespaceLifecycleService awaits in-flight init/heartbeat on destroy without leaving timers or stale leases, and preserves longer PTTLs', async () => {
      let releaseHeartbeat!: () => void;
      const ops: string[] = [];
      let capturedScript = '';
      const redis: any = {
        pipeline: () => ({
          set: vi.fn().mockReturnThis(),
          exec: vi.fn(
            () =>
              new Promise((resolve) => {
                ops.push('heartbeat:start');
                releaseHeartbeat = () => {
                  ops.push('heartbeat:end');
                  resolve([]);
                };
              }),
          ),
        }),
        hscan: vi.fn().mockResolvedValue(['0', ['k1', '1']]),
        eval: vi.fn(async (script: string) => {
          capturedScript = script;
          return 0;
        }),
        evalsha: vi.fn().mockRejectedValue(new Error('NOSCRIPT')),
        del: vi.fn(async () => {
          ops.push('lease:del');
          return 1;
        }),
        set: vi.fn().mockResolvedValue('OK'),
      };

      const svc = new RuntimeNamespaceLifecycleService({
        redis,
        envService: { get: () => '' } as any,
        instanceService: { getInstanceId: () => 'i-1' } as any,
      });

      const initPromise = svc.init();
      await new Promise((r) => setTimeout(r, 10));
      const destroyPromise = svc.onDestroy();
      releaseHeartbeat();
      await Promise.all([initPromise, destroyPromise]);

      expect(ops).toEqual(['heartbeat:start', 'heartbeat:end', 'lease:del']);
      expect((svc as any).renewTimer).toBeUndefined();
      expect((svc as any).managedKeyRenewTimer).toBeUndefined();

      const liveRedis: any = {
        pipeline: () => ({
          set: vi.fn().mockReturnThis(),
          exec: vi.fn().mockResolvedValue([]),
        }),
        hscan: vi.fn().mockResolvedValue(['0', ['long_key', '1']]),
        eval: vi.fn(async (script: string) => {
          capturedScript = script;
          return 0;
        }),
        evalsha: vi.fn().mockRejectedValue(new Error('NOSCRIPT')),
        del: vi.fn().mockResolvedValue(1),
        set: vi.fn().mockResolvedValue('OK'),
      };
      const svc2 = new RuntimeNamespaceLifecycleService({
        redis: liveRedis,
        envService: { get: () => '' } as any,
        instanceService: { getInstanceId: () => 'i-2' } as any,
      });
      await svc2.init();
      await svc2.onDestroy();
      expect(capturedScript).toContain('if pttl < ttl then');
    });

    it('RuntimeMonitorService aborts publish after destroy during emitSample and awaits settlement before clearing telemetry', async () => {
      let resolveSample!: () => void;
      const ops: string[] = [];
      const monitor = new RuntimeMonitorService({
        dynamicWebSocketGateway: {
          getConnectionStats: () => ({ total: 0 }),
          localNamespaceRoomSize: vi.fn().mockResolvedValue(0),
        } as any,
        isolatedExecutorService: {
          getMetrics: () => ({ pool: { activeTasks: 0, waitingTasks: 0 }, workers: [] }),
        } as any,
        runtimeMetricsCollectorService: {
          snapshotAsync: vi.fn(
            () =>
              new Promise((resolve) => {
                ops.push('snapshot:start');
                resolveSample = () => {
                  ops.push('snapshot:end');
                  resolve({ requests: {}, cache: {}, database: {}, flows: {} });
                };
              }),
          ),
          onDestroy: vi.fn().mockResolvedValue(undefined),
        } as any,
        clusterTelemetryService: {
          publish: vi.fn(async () => {
            ops.push('publish');
          }),
          clearCurrentInstance: vi.fn(async () => {
            ops.push('clear');
          }),
        } as any,
        runtimeProcessMetricsService: {
          enable: vi.fn(),
          resetAverages: vi.fn().mockResolvedValue(undefined),
          getProcessSample: () => ({ instance: {}, hardware: {} }),
          pushAverageSample: vi.fn().mockResolvedValue(undefined),
          getAverages: vi.fn().mockResolvedValue({}),
          resetEventLoop: vi.fn(),
          onDestroy: vi.fn().mockResolvedValue(undefined),
        } as any,
        runtimeQueueMetricsService: {
          getQueues: vi.fn().mockResolvedValue({}),
          getQueueTotals: () => ({ depth: 0, failed: 0 }),
        } as any,
        runtimeDbMetricsService: {
          getDbStats: () => ({}),
          getDbPoolTotals: () => ({ used: 0, available: 0, idle: 0, pending: 0 }),
          getClusterStats: vi.fn().mockResolvedValue({}),
        } as any,
        redisAdminService: {} as any,
      });

      const samplePromise = (monitor as any).emitSample({ force: true });
      await new Promise((r) => setTimeout(r, 10));
      const destroyPromise = monitor.onDestroy();
      resolveSample();
      await Promise.all([samplePromise, destroyPromise]);

      expect(ops).toEqual(['snapshot:start', 'snapshot:end', 'clear']);
    });
  });

  describe('S2#8: RedisAdminService buffered key pagination & bounds', () => {
    it('buffers overflow keys across pages without dropping any and bounds sessions + scan iterations', async () => {
      const scan = vi.fn().mockResolvedValue([
        '0',
        Array.from({ length: 25 }, (_, i) => `app-a:user_cache:k_${i}`),
      ]);
      const redis: any = {
        scan,
        eval: vi.fn(async (_s: string, _n: number, ...keys: string[]) =>
          keys.map(() => ['string', -1, -1, 10, 128]),
        ),
        evalsha: vi.fn().mockRejectedValue(new Error('NOSCRIPT')),
      };
      const service = new RedisAdminService({
        redis,
        envService: { get: () => 'app-a' } as any,
        userCacheService: { getQuota: () => null } as any,
      });

      const p1 = await service.listKeys({ sessionId: 's1', page: 1, count: 10 });
      const p2 = await service.listKeys({ sessionId: 's1', page: 2, count: 10 });
      const p3 = await service.listKeys({ sessionId: 's1', page: 3, count: 10 });

      expect(scan).toHaveBeenCalledTimes(1);
      expect(p1.keys).toHaveLength(10);
      expect(p1.hasNextPage).toBe(true);
      expect(p2.keys).toHaveLength(10);
      expect(p2.hasNextPage).toBe(true);
      expect(p3.keys).toHaveLength(5);
      expect(p3.hasNextPage).toBe(false);

      const scanEmpty = vi.fn().mockResolvedValue(['cursor-1', ['other-ns:k1']]);
      const boundedService = new RedisAdminService({
        redis: {
          scan: scanEmpty,
          eval: vi.fn(async (_s: string, _n: number, ...keys: string[]) =>
            keys.map(() => ['string', -1, -1, 10, 128]),
          ),
          evalsha: vi.fn().mockRejectedValue(new Error('NOSCRIPT')),
        } as any,
        envService: { get: () => 'app-a' } as any,
        userCacheService: { getQuota: () => null } as any,
      });

      const emptyPage = await boundedService.listKeys({ count: 10 });
      expect(emptyPage.keys).toEqual([]);
      expect(scanEmpty).toHaveBeenCalledTimes(50);

      for (let i = 0; i < 110; i++) {
        await boundedService.listKeys({ sessionId: `sess-${i}`, count: 10 });
      }
      expect((boundedService as any).keyPageSessions.size).toBe(100);
    });
  });

  describe('S2#9: untruncated snapshot totals & prototype-safe step metrics', () => {
    it('totals all metrics before top-20 slicing and isolates Object.prototype stepKeys', () => {
      const collector = new RuntimeMetricsCollectorService();
      for (let i = 0; i < 25; i++) {
        collector.recordRequest({
          method: 'GET',
          route: `/r/${i}`,
          durationMs: 10,
          statusCode: 200,
        });
        collector.recordQuery({
          op: 'select',
          table: `t_${i}`,
          context: 'api',
          durationMs: i === 0 ? 1 : 500,
          error: i === 0,
        });
        collector.completeFlow({
          flowId: i + 1,
          flowName: `flow_${i}`,
          durationMs: i === 0 ? 1 : 500,
          status: i === 0 ? 'failed' : 'completed',
        });
      }

      expect(() =>
        collector.recordFlowStep({
          flowId: 1,
          flowName: 'flow_0',
          stepKey: 'toString',
          durationMs: 5,
          failed: true,
        }),
      ).not.toThrow();
      expect(() =>
        collector.recordFlowStep({
          flowId: 1,
          flowName: 'flow_0',
          stepKey: '__proto__',
          durationMs: 5,
          failed: true,
        }),
      ).not.toThrow();
      expect(({} as any).toString).toBeTypeOf('function');

      const snap = collector.snapshot();
      expect(snap.requests.routes).toHaveLength(20);
      expect(snap.requests.total).toBe(25);
      expect(snap.database.queries).toHaveLength(20);
      expect(snap.database.totalErrors).toBe(1);
      expect(snap.database.totalSlow).toBe(24);
      expect(snap.flows.rows).toHaveLength(20);
      expect(snap.flows.failed).toBe(1);
      expect(snap.flows.completed).toBe(24);
    });
  });

  describe('S5#6: GraphQLJSON variable resolution in parseLiteral', () => {
    it('resolves GraphQL variables inside inline JSON literals, skips undefined vars, and avoids proto pollution', async () => {
      const schema = new GraphQLSchema({
        query: new GraphQLObjectType({
          name: 'Query',
          fields: {
            echo: {
              type: GraphQLString,
              args: { filter: { type: GraphQLJSON } },
              resolve: (_root, args) => JSON.stringify(args.filter),
            },
          },
        }),
      });

      const res = await graphql({
        schema,
        source:
          'query Q($v: String, $flag: Boolean, $opt: String) { echo(filter: { a: $v, list: [$flag, 0, null], missing: $opt }) }',
        variableValues: { v: 'hello', flag: false },
      });

      expect(res.errors).toBeUndefined();
      const parsed = JSON.parse(String(res.data?.echo));
      expect(parsed).toEqual({
        a: 'hello',
        list: [false, 0, null],
      });

      const protoObj = GraphQLJSON.parseLiteral(
        {
          kind: 'ObjectValue',
          fields: [
            {
              kind: 'ObjectField',
              name: { kind: 'Name', value: '__proto__' },
              value: { kind: 'StringValue', value: 'x' },
            },
          ],
        } as any,
        {},
      ) as Record<string, unknown>;
      expect(Object.prototype.hasOwnProperty.call(protoObj, '__proto__')).toBe(
        true,
      );
      expect(({} as any).polluted).toBeUndefined();
    });
  });

  describe('S5#9: GraphqlService partial reload status, child IDs, and staged rollback', () => {
    function makeGraphqlService(tables: Map<string, any>) {
      const emitter = { emit: vi.fn() };
      const svc = new GraphqlService({
        runtimeRegistryService: {
          requireMetadata: () => ({ tables }),
          getAllEnabledGraphqlDefinitions: () =>
            Array.from(tables.values()).map((t) => ({ tableName: t.name })),
          getMaxQueryDepth: () => 5,
        } as any,
        dynamicResolver: {
          dynamicResolver: vi.fn(),
          dynamicMutationResolver: vi.fn(),
        } as any,
        eventEmitter: emitter as any,
        envService: { isProd: false } as any,
      });
      return { svc, emitter };
    }

    it('sets lastReload status to ok/unchanged on no-op partial reload', async () => {
      const tables = new Map([
        [
          'posts',
          {
            id: 1,
            name: 'posts',
            columns: [{ id: 10, name: 'id', type: 'int', isPrimary: true }],
            relations: [],
          },
        ],
      ]);
      const { svc, emitter } = makeGraphqlService(tables);
      await svc.reloadSchema();

      await svc.reloadSchema({
        table: 'enfyra_route',
        scope: 'partial',
        ids: [99],
      });

      expect(svc.getStatus().lastReload?.status).toBe('ok');
      expect(svc.getStatus().lastReload?.mode).toBe('unchanged');
      expect(emitter.emit).toHaveBeenCalledWith(CACHE_EVENTS.GRAPHQL_LOADED);
    });

    it('matches enfyra_column and enfyra_relation IDs to owning tables and falls back when deleted ID is absent', async () => {
      const tables = new Map([
        [
          'posts',
          {
            id: 1,
            name: 'posts',
            columns: [{ id: 101, name: 'title', type: 'varchar' }],
            relations: [],
          },
        ],
        [
          'users',
          {
            id: 2,
            name: 'users',
            columns: [{ id: 201, name: 'email', type: 'varchar' }],
            relations: [
              { id: 301, propertyName: 'posts', targetTableName: 'posts' },
            ],
          },
        ],
      ]);
      const { svc } = makeGraphqlService(tables);
      await svc.reloadSchema();

      await svc.reloadSchema({
        table: 'enfyra_column',
        scope: 'partial',
        ids: [101],
      });
      expect(svc.getStatus().lastReload?.mode).toBe('incremental:2');

      await svc.reloadSchema({
        table: 'enfyra_column',
        scope: 'partial',
        ids: [999_999],
      });
      expect(svc.getStatus().lastReload?.mode).toBe('full:2');

      await svc.reloadSchema({
        table: 'enfyra_relation',
        scope: 'partial',
        ids: [301],
      });
      expect(svc.getStatus().lastReload?.mode).toBe('incremental:2');
    });

    it('preserves previous schema and registries if reload fails mid-build', async () => {
      const tables = new Map([
        [
          'posts',
          {
            id: 1,
            name: 'posts',
            columns: [{ id: 10, name: 'id', type: 'int', isPrimary: true }],
            relations: [],
          },
        ],
      ]);
      const { svc } = makeGraphqlService(tables);
      await svc.reloadSchema();
      const prevSchema = svc.getSchema();
      const prevCacheKeys = Array.from((svc as any).tableDefCache.keys());

      vi.spyOn(svc as any, 'assembleAndRegisterSchema').mockRejectedValueOnce(
        new Error('assembly failed'),
      );
      await expect(svc.reloadSchema()).rejects.toThrow('assembly failed');

      expect(svc.getSchema()).toBe(prevSchema);
      expect(Array.from((svc as any).tableDefCache.keys())).toEqual(
        prevCacheKeys,
      );
      expect(svc.getStatus().lastReload?.status).toBe('degraded');
    });
  });
});
