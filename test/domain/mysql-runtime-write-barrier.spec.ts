import { describe, expect, it, vi } from 'vitest';
import { isCustomException } from '../../src/domain/exceptions';
import { MySqlRuntimeWriteBarrierService } from '../../src/engines/knex';

describe('MySqlRuntimeWriteBarrierService control transactions', () => {
  it('retries a deadlocked exclusive-fence acquisition before running the callback', async () => {
    const fence = {
      id: 'global',
      isFenced: false,
      fenceEpoch: 0,
      fenceToken: null,
      ownerInstanceId: null,
      mutationId: null,
      leaseExpiresAt: null,
    };
    const makeBuilder = (tableName: string) => {
      const builder: any = {
        where: vi.fn(() => builder),
        forUpdate: vi.fn(() => builder),
        forShare: vi.fn(() => builder),
        count: vi.fn(() => builder),
        insert: vi.fn(async () => [1]),
        delete: vi.fn(async () => 0),
        first: vi.fn(async () =>
          tableName === 'system_runtime_write_fence' ? { ...fence } : { count: 0 },
        ),
        update: vi.fn(async (value: Record<string, unknown>) => {
          if (tableName === 'system_runtime_write_fence') Object.assign(fence, value);
          return 1;
        }),
      };
      return builder;
    };
    const knex: any = vi.fn((tableName: string) => makeBuilder(tableName));
    const deadlock = Object.assign(new Error('Deadlock found when trying to get lock'), {
      code: 'ER_LOCK_DEADLOCK',
      errno: 1213,
    });
    knex.transaction = vi
      .fn()
      .mockRejectedValueOnce(deadlock)
      .mockImplementation(async (callback: (trx: any) => Promise<unknown>) => callback(knex));
    const service = new MySqlRuntimeWriteBarrierService({
      knexService: { getSystemKnex: () => knex } as any,
      instanceService: { getInstanceId: () => 'instance-a' } as any,
    });
    (service as any).readyPromise = Promise.resolve();

    await expect(
      service.runExclusive(
        { mutationId: 'runtime-schema:retry-deadlock' },
        async () => 'done',
      ),
    ).resolves.toBe('done');
    expect(knex.transaction).toHaveBeenCalledTimes(2);
  });

  it('acquires runWithWriteLease via forShare without deleting expired writers in-band', async () => {
    const buildersByTable: Record<string, any[]> = {
      system_runtime_write_fence: [],
      system_runtime_active_writes: [],
    };
    const knex: any = vi.fn((tableName: string) => {
      const builder: any = {
        where: vi.fn(() => builder),
        forUpdate: vi.fn(() => builder),
        forShare: vi.fn(() => builder),
        first: vi.fn(async () =>
          tableName === 'system_runtime_write_fence' ? { id: 'global', isFenced: false } : null,
        ),
        insert: vi.fn(async () => [1]),
        delete: vi.fn(async () => 1),
      };
      (buildersByTable[tableName] ??= []).push(builder);
      return builder;
    });
    knex.transaction = vi.fn(async (cb: (trx: any) => Promise<unknown>) => cb(knex));

    const service = new MySqlRuntimeWriteBarrierService({
      knexService: { getSystemKnex: () => knex } as any,
      instanceService: { getInstanceId: () => 'instance-a' } as any,
    });
    (service as any).readyPromise = Promise.resolve();

    await expect(service.runWithWriteLease(async () => 'ok', 'orders')).resolves.toBe('ok');

    expect(buildersByTable.system_runtime_write_fence[0].forShare).toHaveBeenCalledOnce();
    expect(buildersByTable.system_runtime_write_fence[0].forUpdate).not.toHaveBeenCalled();
    // 1st writer builder is inside trx (insert only, no delete); 2nd is finally delete({ token })
    expect(buildersByTable.system_runtime_active_writes[0].delete).not.toHaveBeenCalled();
    expect(buildersByTable.system_runtime_active_writes[0].insert).toHaveBeenCalledOnce();
    expect(buildersByTable.system_runtime_active_writes[1].where).toHaveBeenCalledWith({
      token: expect.any(String),
    });
    expect(buildersByTable.system_runtime_active_writes[1].delete).toHaveBeenCalledOnce();
    service.onDestroy();
  });

  it('sweeps expired writers periodically and stops after onDestroy', async () => {
    vi.useFakeTimers();
    try {
      const deleteCalls: any[] = [];
      const knex: any = vi.fn(() => {
        const builder: any = {
          where: vi.fn((...args: any[]) => {
            deleteCalls.push(args);
            return builder;
          }),
          delete: vi.fn(async () => 0),
        };
        return builder;
      });
      const service = new MySqlRuntimeWriteBarrierService({
        knexService: { getSystemKnex: () => knex } as any,
        instanceService: { getInstanceId: () => 'instance-a' } as any,
      });
      (service as any).readyPromise = Promise.resolve();

      await (service as any).ensureReady();
      expect(deleteCalls).toHaveLength(0);

      await vi.advanceTimersByTimeAsync(30_000);
      expect(deleteCalls).toHaveLength(1);
      expect(deleteCalls[0][0]).toBe('expiresAt');
      expect(deleteCalls[0][1]).toBe('<=');

      service.onDestroy();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(deleteCalls).toHaveLength(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it('rejects active schema_locked fence with a 503 CustomException in runWithWriteLease and runExclusive', async () => {
    const fencedRow = {
      id: 'global',
      isFenced: true,
      mutationId: 'runtime-schema:active',
      ownerInstanceId: 'instance-other',
      leaseExpiresAt: new Date(Date.now() + 30_000),
    };
    const makeBuilder = () => {
      const builder: any = {
        where: vi.fn(() => builder),
        forUpdate: vi.fn(() => builder),
        forShare: vi.fn(() => builder),
        first: vi.fn(async () => fencedRow),
        insert: vi.fn(async () => [1]),
        delete: vi.fn(async () => 0),
      };
      return builder;
    };
    const knex: any = vi.fn(() => makeBuilder());
    knex.transaction = vi.fn(async (cb: (trx: any) => Promise<unknown>) => cb(knex));

    const service = new MySqlRuntimeWriteBarrierService({
      knexService: { getSystemKnex: () => knex } as any,
      instanceService: { getInstanceId: () => 'instance-a' } as any,
    });
    (service as any).readyPromise = Promise.resolve();

    const writeErr = await service
      .runWithWriteLease(async () => 'never', 'orders')
      .catch((e) => e);
    expect(isCustomException(writeErr)).toBe(true);
    expect(writeErr.statusCode).toBe(503);
    expect(writeErr.errorCode).toBe('SERVICE_UNAVAILABLE');
    expect(writeErr.details).toMatchObject({
      reason: 'schema_locked',
      mutationId: 'runtime-schema:active',
    });

    const schemaErr = await service
      .runExclusive({ mutationId: 'runtime-schema:next' }, async () => 'never')
      .catch((e) => e);
    expect(isCustomException(schemaErr)).toBe(true);
    expect(schemaErr.statusCode).toBe(503);
    expect(schemaErr.errorCode).toBe('SERVICE_UNAVAILABLE');
    expect(schemaErr.details).toMatchObject({
      reason: 'schema_locked',
      mutationId: 'runtime-schema:active',
    });

    service.onDestroy();
  });
});
