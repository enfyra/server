import { describe, expect, it, vi } from 'vitest';
import { RuntimeMetricsCollectorService } from '../../src/shared/services';

function createRedisMock() {
  const lists = new Map<string, string[]>();
  const hashes = new Map<string, Record<string, string>>();
  const ttls: Array<{ key: string; ttlMs: number }> = [];
  const hget = vi.fn(
    async (key: string, field: string) => hashes.get(key)?.[field] ?? null,
  );
  const hgetall = vi.fn(async (key: string) => hashes.get(key) ?? {});
  const hset = vi.fn();
  const redis = {
    pipeline: () => {
      const operations: Array<() => void> = [];
      const pipeline = {
        lpush: (key: string, value: string) => {
          operations.push(() => {
            const list = lists.get(key) ?? [];
            list.unshift(value);
            lists.set(key, list);
          });
          return pipeline;
        },
        ltrim: (key: string, _start: number, stop: number) => {
          operations.push(() => {
            const list = lists.get(key) ?? [];
            lists.set(key, list.slice(0, stop + 1));
          });
          return pipeline;
        },
        hset: (key: string, field: string, value: string) => {
          hset(key, field, value);
          operations.push(() => {
            const hash = hashes.get(key) ?? {};
            hash[field] = value;
            hashes.set(key, hash);
          });
          return pipeline;
        },
        pexpire: (key: string, ttlMs: number) => {
          operations.push(() => {
            ttls.push({ key, ttlMs });
          });
          return pipeline;
        },
        exec: async () => {
          operations.forEach((operation) => operation());
          return [];
        },
      };
      return pipeline;
    },
    hget,
    hgetall,
    lrange: async (key: string) => lists.get(key) ?? [],
  };
  return { redis, lists, hashes, ttls, hget, hgetall, hset };
}

describe('RuntimeMetricsCollectorService', () => {
  it('groups query metrics by execution context', async () => {
    const collector = new RuntimeMetricsCollectorService();

    await collector.runWithQueryContext('cache', () =>
      collector.trackQuery({ op: 'find', table: 'enfyra_route' }, async () => true),
    );
    await collector.runWithQueryContext('flow', () =>
      collector.trackQuery({ op: 'find', table: 'enfyra_route' }, async () => true),
    );

    expect(collector.snapshot().database.queries).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          context: 'cache',
          op: 'find',
          table: 'enfyra_route',
          count: 1,
        }),
        expect.objectContaining({
          context: 'flow',
          op: 'find',
          table: 'enfyra_route',
          count: 1,
        }),
      ]),
    );
  });

  it('keeps cache reload step health in recent snapshots', () => {
    const collector = new RuntimeMetricsCollectorService();

    collector.recordCacheReload({
      flow: 'route',
      table: 'enfyra_route',
      scope: 'full',
      status: 'failed',
      durationMs: 12,
      steps: [
        { name: 'route', durationMs: 12, status: 'failed', error: 'boom' },
      ],
      startedAt: '2026-04-28T00:00:00.000Z',
      completedAt: '2026-04-28T00:00:00.012Z',
      error: 'boom',
    });

    expect(collector.snapshot().cache.recent[0]).toEqual(
      expect.objectContaining({
        flow: 'route',
        table: 'enfyra_route',
        status: 'failed',
        steps: [
          { name: 'route', durationMs: 12, status: 'failed', error: 'boom' },
        ],
      }),
    );
    expect(collector.snapshot().cache.recent[0]).not.toHaveProperty('instanceId');
  });

  it('stores cache reload history in Redis when available', async () => {
    const { redis, ttls } = createRedisMock();
    const collector = new RuntimeMetricsCollectorService({
      redis: redis as any,
      envService: { get: () => 'test-node' } as any,
      instanceService: { getInstanceId: () => 'inst-a' } as any,
    });

    collector.recordCacheReload({
      flow: 'metadata',
      table: 'enfyra_table',
      scope: 'full',
      status: 'success',
      durationMs: 5,
      steps: [{ name: 'metadata', durationMs: 5, status: 'success' }],
      startedAt: '2026-04-28T00:00:00.000Z',
      completedAt: '2026-04-28T00:00:00.005Z',
    });

    await new Promise((resolve) => setTimeout(resolve, 0));

    expect((await collector.snapshotAsync()).cache.recent[0]).toEqual(
      expect.objectContaining({
        instanceId: 'inst-a',
        flow: 'metadata',
        table: 'enfyra_table',
      }),
    );
    expect(ttls).toContainEqual(
      expect.objectContaining({
        key: 'test-node:runtime-monitor:cache-reloads',
        ttlMs: 60 * 60 * 1000,
      }),
    );
  });

  it('keeps request, query, and flow monitor metrics in RAM without Redis hash writes or reads', async () => {
    const { redis, ttls, hget, hgetall, hset } = createRedisMock();
    const collector = new RuntimeMetricsCollectorService({
      redis: redis as any,
      envService: { get: () => 'test-node' } as any,
      instanceService: { getInstanceId: () => 'inst-a' } as any,
    });

    collector.recordRequest({
      method: 'GET',
      route: '/orders',
      statusCode: 200,
      durationMs: 30,
    });
    collector.recordRequest({
      method: 'GET',
      route: '/orders',
      statusCode: 200,
      durationMs: 10,
    });
    collector.recordRequest({
      method: 'GET',
      route: '/orders',
      statusCode: 200,
      durationMs: 20,
    });
    await collector.trackQuery(
      { context: 'runtime', op: 'find', table: 'order_definition' },
      async () => true,
    );
    collector.startFlow(1, 'sync');
    collector.recordFlowStep({
      flowId: 1,
      flowName: 'sync',
      stepKey: 'load',
      durationMs: 7,
    });
    collector.completeFlow({
      flowId: 1,
      flowName: 'sync',
      durationMs: 20,
      status: 'completed',
    });

    const snapshot = await collector.snapshotAsync();
    expect(hget).not.toHaveBeenCalled();
    expect(hgetall).not.toHaveBeenCalled();
    expect(hset).not.toHaveBeenCalled();

    expect(snapshot.requests.routes[0]).toEqual(
      expect.objectContaining({
        method: 'GET',
        route: '/orders',
        count: 3,
        p50Ms: 20,
        p95Ms: 30,
        p99Ms: 30,
      }),
    );
    expect(snapshot.database.queries[0]).toEqual(
      expect.objectContaining({
        context: 'runtime',
        op: 'find',
        table: 'order_definition',
        count: 1,
      }),
    );
    expect(snapshot.flows.rows[0]).toEqual(
      expect.objectContaining({
        flowId: 1,
        flowName: 'sync',
        completed: 1,
      }),
    );
    expect(ttls).toEqual([]);
  });

  it('caps request metric map at 2000 routes and collapses overflow to __other__', () => {
    const collector = new RuntimeMetricsCollectorService();

    for (let i = 0; i < 2005; i++) {
      collector.recordRequest({
        method: 'GET',
        route: `/missing/${i}`,
        statusCode: 404,
        durationMs: 1,
      });
    }

    const routes = collector.snapshot().requests.routes;
    expect((collector as any).requests.size).toBe(2001);
    expect(routes).toHaveLength(20);
    const other = routes.find((item) => item.route === '__other__');
    expect(other).toMatchObject({
      method: 'GET',
      route: '__other__',
      count: 5,
      status4xx: 5,
    });
  });
});
