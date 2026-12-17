import { describe, expect, it, vi } from 'vitest';
import { RuntimeNamespaceLifecycleService } from '../../src/engines/cache';

class FakePipeline {
  private readonly ops: Array<() => void> = [];

  constructor(private readonly redis: FakeRedis) {}

  set(key: string, value: string, mode?: string, ttlMs?: number) {
    this.ops.push(() => this.redis.setSync(key, value, mode, ttlMs));
    return this;
  }

  hset(key: string, field: string, value: string) {
    this.ops.push(() => this.redis.hsetSync(key, field, value));
    return this;
  }

  hdel(key: string, field: string) {
    this.ops.push(() => this.redis.hdelSync(key, field));
    return this;
  }

  pexpire(key: string, ttlMs: number) {
    this.ops.push(() => this.redis.pexpireSync(key, ttlMs));
    return this;
  }

  async exec() {
    for (const operation of this.ops) operation();
    return [];
  }
}

class FakeRedis {
  values = new Map<string, string>();
  hashes = new Map<string, Map<string, string>>();
  expiries = new Map<string, number>();
  expireAt = new Map<string, number>();
  evalCalls = 0;
  pttlCalls = 0;
  setCalls: Array<{ key: string; nx: string | undefined }> = [];

  pipeline() {
    return new FakePipeline(this);
  }

  multi() {
    return new FakePipeline(this);
  }

  async set(
    key: string,
    value: string,
    mode?: string,
    ttlMs?: number,
    nx?: string,
  ) {
    this.setCalls.push({ key, nx });
    if (nx === 'NX' && this.hasKey(key)) return null;
    this.setSync(key, value, mode, ttlMs);
    return 'OK';
  }

  async del(...keys: string[]) {
    return keys.reduce((count, key) => count + this.delSync(key), 0);
  }

  async pexpire(key: string, ttlMs: number) {
    this.pexpireSync(key, ttlMs);
    return this.hasKey(key) ? 1 : 0;
  }

  async pttl(key: string) {
    this.pttlCalls += 1;
    if (!this.hasKey(key)) return -2;
    return this.expiries.get(key) ?? -1;
  }

  async eval(
    script: string,
    numKeys: number,
    ...args: Array<string | number>
  ) {
    this.evalCalls += 1;
    const keys = args.slice(0, numKeys).map(String);
    const argv = args.slice(numKeys);
    if (script.includes("redis.call('GET', KEYS[1])")) {
      const lockKey = keys[0]!;
      const owner = String(argv[0] ?? '');
      if (this.values.get(lockKey) === owner) {
        return this.delSync(lockKey);
      }
      return 0;
    }
    const registryKey = keys[0]!;
    const ttlMs = Number(argv[0]);
    let renewed = 0;
    for (let i = 1; i < keys.length; i++) {
      const key = keys[i]!;
      const pttl = !this.hasKey(key) ? -2 : (this.expiries.get(key) ?? -1);
      if (pttl > 0) {
        this.pexpireSync(key, ttlMs);
        renewed += 1;
      } else {
        this.hdelSync(registryKey, key);
      }
    }
    this.pexpireSync(registryKey, ttlMs);
    return renewed;
  }

  async hset(key: string, field: string, value: string) {
    this.hsetSync(key, field, value);
    return 1;
  }

  async hdel(key: string, field: string) {
    return this.hdelSync(key, field);
  }

  async hscan(key: string, cursor: string) {
    const fields = [...(this.hashes.get(key)?.entries() ?? [])].flatMap(
      ([field, value]) => [field, value],
    );
    return [cursor === '0' ? '0' : cursor, cursor === '0' ? fields : []];
  }

  setSync(key: string, value: string, mode?: string, ttlMs?: number) {
    this.values.set(key, value);
    if (mode === 'PX' && typeof ttlMs === 'number') {
      this.pexpireSync(key, ttlMs);
    }
  }

  hsetSync(key: string, field: string, value: string) {
    const hash = this.hashes.get(key) ?? new Map<string, string>();
    hash.set(field, value);
    this.hashes.set(key, hash);
  }

  hdelSync(key: string, field: string) {
    return this.hashes.get(key)?.delete(field) ? 1 : 0;
  }

  pexpireSync(key: string, ttlMs: number) {
    if (this.hasKey(key)) {
      this.expiries.set(key, ttlMs);
      this.expireAt.set(key, Date.now() + ttlMs);
    }
  }

  delSync(key: string) {
    const existed = this.values.delete(key) || this.hashes.delete(key);
    this.expiries.delete(key);
    this.expireAt.delete(key);
    return existed ? 1 : 0;
  }

  hasKey(key: string) {
    const deadline = this.expireAt.get(key);
    if (deadline !== undefined && Date.now() >= deadline) {
      this.delSync(key);
      return false;
    }
    return this.values.has(key) || this.hashes.has(key);
  }
}

function createService(
  redis: FakeRedis,
  overrides: {
    instanceId?: string;
    keyTtlMs?: number;
    leaseTtlMs?: number;
    renewIntervalMs?: number;
  } = {},
) {
  return new RuntimeNamespaceLifecycleService({
    redis: redis as any,
    instanceService: {
      getInstanceId: () => overrides.instanceId ?? 'inst-a',
    } as any,
    envService: {
      get: (key: string) => {
        if (key === 'NODE_NAME') return 'app-a';
        if (key === 'REDIS_NAMESPACE_KEY_TTL_MS')
          return overrides.keyTtlMs ?? 10000;
        if (key === 'REDIS_NAMESPACE_LEASE_TTL_MS')
          return overrides.leaseTtlMs ?? 1000;
        if (key === 'REDIS_NAMESPACE_RENEW_INTERVAL_MS')
          return overrides.renewIntervalMs ?? 1000000;
        if (key === 'NODE_ENV') return 'test';
        return undefined;
      },
    } as any,
  });
}

describe('RuntimeNamespaceLifecycleService', () => {
  it('renews registered lifecycle-managed keys only', async () => {
    const redis = new FakeRedis();
    const service = createService(redis);
    const managedKey = 'app-a:runtime_cache:route';
    const explicitTtlKey = 'app-a:runtime_cache:route:lock';
    const bullMqKey = 'app-a:sys_flow-execution:repeat:flow-schedule-13';

    redis.values.set(managedKey, 'snapshot');
    redis.values.set(explicitTtlKey, 'lock-token');
    redis.values.set(bullMqKey, 'scheduler');
    redis.expiries.set(managedKey, 100);
    redis.expiries.set(explicitTtlKey, 30000);
    await service.registerManagedKey(managedKey);

    await service.renewCurrentNamespaceKeys();

    expect((service as any).renewSystemQueueKeys).toBeUndefined();
    expect(redis.expiries.get(managedKey)).toBe(10000);
    expect(redis.expiries.get(explicitTtlKey)).toBe(30000);
    expect(redis.expiries.has(bullMqKey)).toBe(false);
  });

  it('removes expired and manually deleted entries from the managed registry', async () => {
    const redis = new FakeRedis();
    const service = createService(redis);
    const deletedKey = 'app-a:runtime_cache:metadata';

    await service.registerManagedKey(deletedKey);
    await service.renewCurrentNamespaceKeys();

    expect(
      redis.hashes
        .get('app-a:runtime_lifecycle:managed_cache_keys')
        ?.has(deletedKey),
    ).toBe(false);
  });

  it('does not extend a lease from a previous process', async () => {
    const redis = new FakeRedis();
    redis.values.set('app-a:runtime_lifecycle:lease:previous-instance', 'old');
    redis.expiries.set('app-a:runtime_lifecycle:lease:previous-instance', 100);

    const service = createService(redis);
    await service.renewCurrentNamespaceKeys();

    expect(redis.expiries.get('app-a:runtime_lifecycle:lease:inst-a')).toBe(
      1000,
    );
    expect(
      redis.expiries.get('app-a:runtime_lifecycle:lease:previous-instance'),
    ).toBe(100);
  });

  it('batches managed key renewal via Lua EVAL in chunks of 250 without per-key PTTL calls', async () => {
    const redis = new FakeRedis();
    const service = createService(redis);
    const liveKeys: string[] = [];
    for (let i = 0; i < 300; i++) {
      const key = `app-a:runtime_cache:k${i}`;
      liveKeys.push(key);
      if (i < 290) {
        redis.values.set(key, 'v');
        redis.expiries.set(key, 100);
      }
    }
    await service.registerManagedKeys(liveKeys);

    await service.renewCurrentNamespaceKeys();

    expect(redis.pttlCalls).toBe(0);
    expect(redis.evalCalls).toBe(2);
    expect(redis.expiries.get('app-a:runtime_cache:k0')).toBe(10000);
    expect(redis.expiries.get('app-a:runtime_cache:k289')).toBe(10000);
    expect(
      redis.hashes
        .get('app-a:runtime_lifecycle:managed_cache_keys')
        ?.has('app-a:runtime_cache:k299'),
    ).toBe(false);
  });

  it('separates fast heartbeat cadence from slower managed-key renew cadence', async () => {
    vi.useFakeTimers();
    try {
      const redis = new FakeRedis();
      const key = 'app-a:runtime_cache:route';
      redis.values.set(key, 'v');
      redis.expiries.set(key, 500);
      const service = createService(redis, {
        keyTtlMs: 60_000,
        leaseTtlMs: 6_000,
        renewIntervalMs: 2_000,
      });
      await service.registerManagedKey(key);

      await service.init();
      const initialEvalCalls = redis.evalCalls;
      expect(initialEvalCalls).toBe(1);
      const leaseBefore = Number(
        new Date(
          JSON.parse(
            redis.values.get('app-a:runtime_lifecycle:lease:inst-a') ?? '{}',
          ).updatedAt,
        ),
      );

      await vi.advanceTimersByTimeAsync(6_000);
      expect(redis.evalCalls).toBe(initialEvalCalls);
      const leaseAfterHeartbeat = Number(
        new Date(
          JSON.parse(
            redis.values.get('app-a:runtime_lifecycle:lease:inst-a') ?? '{}',
          ).updatedAt,
        ),
      );
      expect(leaseAfterHeartbeat).toBeGreaterThan(leaseBefore);

      await vi.advanceTimersByTimeAsync(15_000);
      expect(redis.evalCalls).toBe(initialEvalCalls + 1);

      await service.onDestroy();
    } finally {
      vi.useRealTimers();
    }
  });

  it('coordinates scheduled managed-key renew across replicas with an NX lock and releases on error', async () => {
    const redis = new FakeRedis();
    const key = 'app-a:runtime_cache:route';
    redis.values.set(key, 'v');
    redis.expiries.set(key, 500);

    const a = createService(redis, { instanceId: 'inst-a', keyTtlMs: 60_000 });
    const b = createService(redis, { instanceId: 'inst-b', keyTtlMs: 60_000 });
    await a.registerManagedKey(key);

    await a.init();
    await b.init();
    expect(redis.evalCalls).toBe(1);

    await a.onDestroy();
    await b.onDestroy();

    // If first replica throws mid-renew, lock is released so next replica succeeds
    redis.delSync('app-a:runtime_lifecycle:renew_lock');
    const c = createService(redis, { instanceId: 'inst-c', keyTtlMs: 60_000 });
    const d = createService(redis, { instanceId: 'inst-d', keyTtlMs: 60_000 });
    const origEval = redis.eval.bind(redis);
    let failFirst = true;
    redis.eval = async (script, numKeys, ...args) => {
      if (failFirst && !script.includes("redis.call('GET'")) {
        failFirst = false;
        throw new Error('transient redis error');
      }
      return origEval(script, numKeys, ...args);
    };

    await c.init();
    expect(redis.values.has('app-a:runtime_lifecycle:renew_lock')).toBe(false);
    await d.init();
    expect(redis.values.get('app-a:runtime_lifecycle:renew_lock')).toBe('inst-d');

    await c.onDestroy();
    await d.onDestroy();
  });
});
