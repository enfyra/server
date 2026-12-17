import { describe, expect, it, vi } from 'vitest';
import { RedisCacheService } from '../../src/engines/cache/services/redis-cache.service';
import type { RedisCachePolicy } from '../../src/engines/cache/types/redis-cache-policy.types';

const SYSTEM_POLICY: RedisCachePolicy = {
  keyPrefix: '',
  clearAllMode: 'namespace',
};

function makeSystemCache(redis: any, nodeName: string | null) {
  return new RedisCacheService({
    redis,
    envService: {
      get: (key: string) => (key === 'NODE_NAME' ? nodeName : null),
    } as any,
    runtimeNamespaceLifecycleService: {
      getKeyTtlMs: () => 7000,
      registerManagedKey: vi.fn(async () => {}),
      unregisterManagedKey: vi.fn(async () => {}),
    } as any,
    policy: SYSTEM_POLICY,
  });
}

describe('RedisCacheService — system policy', () => {
  it('stores zero-ttl values with namespace lifecycle ttl when available', async () => {
    const redis = {
      set: vi.fn(async () => 'OK'),
    };
    const service = makeSystemCache(redis, 'app-a');

    await service.set('auth:oauth-exchange:pending:code', { ok: true }, 0);

    expect(redis.set).toHaveBeenCalledWith(
      'app-a:auth:oauth-exchange:pending:code',
      JSON.stringify({ ok: true }),
      'PX',
      7000,
    );
  });

  it('acquires zero-ttl locks with namespace lifecycle ttl when available', async () => {
    const redis = {
      set: vi.fn(async () => 'OK'),
    };
    const service = makeSystemCache(redis, 'app-a');

    await service.acquire('lock:boot', 'token', 0);

    expect(redis.set).toHaveBeenCalledWith(
      'app-a:lock:boot',
      'token',
      'PX',
      7000,
      'NX',
    );
  });

  it('scopes coordination keys to the app namespace', async () => {
    const redis = {
      set: vi.fn(async () => 'OK'),
    };

    await makeSystemCache(redis, 'app-a').acquire(
      'sys:provision_init_lock',
      'token-a',
      7000,
    );
    await makeSystemCache(redis, 'app-a').acquire(
      'sys:provision_init_lock',
      'token-b',
      7000,
    );
    await makeSystemCache(redis, 'app-b').acquire(
      'sys:provision_init_lock',
      'token-c',
      7000,
    );

    expect(redis.set.mock.calls.map(([key]) => key)).toEqual([
      'app-a:sys:provision_init_lock',
      'app-a:sys:provision_init_lock',
      'app-b:sys:provision_init_lock',
    ]);
  });

  it('renews a lock only while the caller still owns it', async () => {
    const redis = {
      eval: vi.fn(async () => 1),
    };
    const service = makeSystemCache(redis, 'app-a');

    await expect(service.renew('lock:boot', 'token', 7000)).resolves.toBe(true);

    expect(redis.eval).toHaveBeenCalledWith(
      expect.stringContaining('pexpire'),
      1,
      'app-a:lock:boot',
      'token',
      7000,
    );
  });

  it('reports a lost lock instead of recreating it during renewal', async () => {
    const service = new RedisCacheService({
      redis: {
        eval: vi.fn(async () => 0),
      } as any,
      envService: {
        get: () => null,
      } as any,
      policy: SYSTEM_POLICY,
    });

    await expect(service.renew('lock:boot', 'stale-token', 7000)).resolves.toBe(
      false,
    );
  });

  it('refreshes a cache value only while it still matches the expected state', async () => {
    const redis = {
      eval: vi.fn(async () => 1),
    };
    const service = makeSystemCache(redis, 'app-a');

    await expect(
      service.compareAndSet('auth:api-token:token-1', { version: 1 }, { version: 2 }, 60000),
    ).resolves.toBe(true);

    expect(redis.eval).toHaveBeenCalledWith(
      expect.stringContaining('redis.call("set"'),
      1,
      'app-a:auth:api-token:token-1',
      JSON.stringify({ version: 1 }),
      JSON.stringify({ version: 2 }),
      60000,
    );
  });

  it('writes related cache entries only while the revocation guard is absent', async () => {
    const redis = {
      eval: vi.fn(async () => 1),
    };
    const service = makeSystemCache(redis, 'app-a');

    await expect(
      service.setManyIfKeyAbsent('auth:api-token:revoked:token-1', [
        {
          key: 'auth:api-token:token-1',
          value: { id: 'token-1' },
          ttlMs: 60000,
        },
        {
          key: 'auth:api-token:hash:hash-1',
          value: { id: 'token-1' },
          ttlMs: 60000,
        },
      ]),
    ).resolves.toBe(true);

    expect(redis.eval).toHaveBeenCalledWith(
      expect.stringContaining('redis.call("exists"'),
      3,
      'app-a:auth:api-token:revoked:token-1',
      'app-a:auth:api-token:token-1',
      'app-a:auth:api-token:hash:hash-1',
      JSON.stringify({ id: 'token-1' }),
      60000,
      JSON.stringify({ id: 'token-1' }),
      60000,
    );
  });

  it('marks revocation and deletes token states in one Redis script', async () => {
    const redis = {
      eval: vi.fn(async () => null),
    };
    const service = makeSystemCache(redis, 'app-a');

    await service.setManyAndDelete(
      [
        {
          key: 'auth:api-token:revoked:token-1',
          value: true,
          ttlMs: 900000,
        },
      ],
      ['auth:api-token:token-1', 'auth:api-token:hash:hash-1'],
    );

    expect(redis.eval).toHaveBeenCalledWith(
      expect.stringContaining('redis.call("del"'),
      3,
      'app-a:auth:api-token:revoked:token-1',
      'app-a:auth:api-token:token-1',
      'app-a:auth:api-token:hash:hash-1',
      1,
      'true',
      900000,
    );
  });

  it('reads and removes a one-time value in a single server round-trip', async () => {
    const redis = {
      getdel: vi.fn(async () => JSON.stringify({ ok: true })),
    };
    const service = makeSystemCache(redis, 'app-a');

    await expect(service.getAndDelete('auth:oauth-exchange:code:abc')).resolves.toEqual({ ok: true });
    expect(redis.getdel).toHaveBeenCalledWith('app-a:auth:oauth-exchange:code:abc');
  });

  it('returns null when the one-time value is already gone', async () => {
    const redis = {
      getdel: vi.fn(async () => null),
    };
    const service = makeSystemCache(redis, 'app-a');

    await expect(service.getAndDelete('auth:oauth-exchange:code:abc')).resolves.toBeNull();
  });

  it('uses evalsha with NOSCRIPT fallback to eval and batches managed key unregistration', async () => {
    const evalsha = vi
      .fn()
      .mockRejectedValueOnce(new Error('NOSCRIPT No matching script. Please use EVAL.'))
      .mockResolvedValueOnce(1);
    const evalMock = vi.fn(async () => 1);
    const unregisterManagedKeys = vi.fn(async () => {});
    const unregisterManagedKey = vi.fn(async () => {});
    const service = new RedisCacheService({
      redis: {
        eval: evalMock,
        evalsha,
      } as any,
      envService: { get: () => 'app-a' } as any,
      runtimeNamespaceLifecycleService: {
        getKeyTtlMs: () => 7000,
        getManagedKeyRegistryKey: () => 'app-a:runtime_lifecycle:managed_cache_keys',
        registerManagedKey: vi.fn(async () => {}),
        unregisterManagedKey,
        unregisterManagedKeys,
      } as any,
      policy: SYSTEM_POLICY,
    });

    await service.setManyIfKeyAbsent('guard', [
      { key: 'k1', value: 'v1', ttlMs: 1000 },
      { key: 'k2', value: 'v2', ttlMs: 1000 },
    ]);
    expect(evalsha).toHaveBeenCalledTimes(1);
    expect(evalMock).toHaveBeenCalledTimes(1);
    expect(unregisterManagedKeys).toHaveBeenCalledTimes(1);
    expect(unregisterManagedKey).not.toHaveBeenCalled();

    await service.deleteKey('k1');
    expect(evalsha).toHaveBeenCalledTimes(2);
    expect(evalMock).toHaveBeenCalledTimes(1);
  });

  it('folds system set, deleteKey, and getAndDelete into one Lua RTT when registry key is available', async () => {
    const redis = {
      eval: vi.fn(async () => null),
      evalsha: vi.fn(async (sha: string) =>
        sha ? JSON.stringify({ ok: true }) : null,
      ),
      set: vi.fn(),
      del: vi.fn(),
      getdel: vi.fn(),
    };
    const service = new RedisCacheService({
      redis: redis as any,
      envService: { get: () => 'app-a' } as any,
      runtimeNamespaceLifecycleService: {
        getKeyTtlMs: () => 7000,
        getManagedKeyRegistryKey: () => 'app-a:runtime_lifecycle:managed_cache_keys',
        registerManagedKey: vi.fn(async () => {}),
        unregisterManagedKey: vi.fn(async () => {}),
        unregisterManagedKeys: vi.fn(async () => {}),
      } as any,
      policy: SYSTEM_POLICY,
    });

    await service.set('item', { ok: true }, 0);
    await service.deleteKey('item');
    await expect(service.getAndDelete('item')).resolves.toEqual({ ok: true });

    expect(redis.evalsha).toHaveBeenCalledTimes(3);
    expect(redis.set).not.toHaveBeenCalled();
    expect(redis.del).not.toHaveBeenCalled();
    expect(redis.getdel).not.toHaveBeenCalled();
  });
});
