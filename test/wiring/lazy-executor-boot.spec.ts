import { afterEach, describe, expect, it, vi } from 'vitest';
import { asValue } from 'awilix';
import { buildContainer } from '../../src/container';

function createStubRedis() {
  const pipeline = {
    del: () => pipeline,
    zrem: () => pipeline,
    exec: async () => [],
  };
  return {
    get: async () => null,
    set: async () => 'OK',
    del: async () => 0,
    hget: async () => null,
    hset: async () => 0,
    hdel: async () => 0,
    hgetall: async () => ({}),
    pipeline: () => pipeline,
    quit: async () => 'OK',
    disconnect: () => {},
  };
}

describe('Lazy executor instantiation at Server boot', () => {
  it('resolves executorEngineService, executorMetricsReader, runtimeMonitorService, and flowExecutionQueueService without spawning executor workers', async () => {
    const container = buildContainer();
    const stubQueue = { close: async () => {} };
    container.register({
      redis: asValue(createStubRedis()),
      flowQueue: asValue(stubQueue),
      fileCleanupQueue: asValue(stubQueue),
      cleanupQueue: asValue(stubQueue),
      mongoPhysicalMigrationQueue: asValue(stubQueue),
    });

    try {
      const reader = container.resolve('executorMetricsReader');
      expect(reader.isInitialized()).toBe(false);

      const idleMetrics = reader.getMetrics();
      expect(idleMetrics.pool.workers).toEqual([]);
      expect(idleMetrics.pool.activeTasks).toBe(0);
      expect(idleMetrics.tuning.maxConcurrentWorkers).toBeGreaterThanOrEqual(1);
      expect(reader.isInitialized()).toBe(false);

      expect(container.resolve('executorEngineService')).toBeDefined();
      expect(container.resolve('runtimeMonitorService')).toBeDefined();
      expect(container.resolve('flowExecutionQueueService')).toBeDefined();
      expect(reader.isInitialized()).toBe(false);
    } finally {
      await container.dispose();
    }
  });

  it('activates executor metrics once isolatedExecutorService is explicitly resolved', async () => {
    const container = buildContainer();
    container.register({
      redis: asValue(createStubRedis()),
      runtimeRegistryService: asValue({ getPackages: () => [] }),
    });
    try {
      const reader = container.resolve('executorMetricsReader');
      expect(reader.isInitialized()).toBe(false);

      const isolated = container.resolve('isolatedExecutorService');
      expect(isolated).toBeDefined();
      expect(reader.isInitialized()).toBe(true);

      const liveMetrics = reader.getMetrics();
      expect(liveMetrics.pool.workers.length).toBe(1);

      const waitHelper = {
        $helpers: { wait: () => new Promise((resolve) => setTimeout(resolve, 60)) },
      };
      const [first, second] = await Promise.all([
        isolated.run('await $ctx.$helpers.wait(); return 1;', waitHelper, 5000),
        isolated.run('await $ctx.$helpers.wait(); return 2;', waitHelper, 5000),
      ]);
      expect([first, second]).toEqual([1, 2]);
      expect(reader.getMetrics().pool.workers.length).toBe(1);
    } finally {
      await container.dispose();
    }
  });

  it('scales idle and active executor tuning by ENFYRA_SERVER_WORKERS', async () => {
    vi.resetModules();
    vi.stubEnv('ENFYRA_SERVER_WORKERS', '4');
    const { buildContainer: buildMultiWorkerContainer } = await import(
      '../../src/container'
    );
    const { computeEngineTuning, getEffectiveCpuCount, getEffectiveMemoryBytes } =
      await import('@enfyra/kernel');
    const expected = computeEngineTuning({
      logicalCpuCount: Number(getEffectiveCpuCount()),
      totalMemoryBytes: Number(getEffectiveMemoryBytes()),
      serverWorkerCount: 4,
    });
    const container = buildMultiWorkerContainer();
    container.register({
      redis: asValue(createStubRedis()),
    });
    try {
      const reader = container.resolve('executorMetricsReader');
      expect(reader.getMetrics().tuning).toEqual(expected);
    } finally {
      await container.dispose();
      vi.unstubAllEnvs();
      vi.resetModules();
    }
  });
});

afterEach(() => {
  vi.unstubAllEnvs();
});
