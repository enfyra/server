import { describe, expect, it } from 'vitest';
import { RedisCacheService } from '../../src/engines/cache';

class FakePipeline {
  private readonly ops: Array<() => void> = [];

  constructor(private readonly redis: FakeRedis) {}

  hset(key: string, field: string, value: any) {
    this.ops.push(() => this.redis.hsetSync(key, field, String(value)));
    return this;
  }

  hdel(key: string, field: string) {
    this.ops.push(() => this.redis.hdelSync(key, field));
    return this;
  }

  zadd(key: string, score: number, value: string) {
    this.ops.push(() => this.redis.zaddSync(key, score, value));
    return this;
  }

  zrem(key: string, value: string) {
    this.ops.push(() => this.redis.zremSync(key, value));
    return this;
  }

  incrby(key: string, amount: number) {
    this.ops.push(() => this.redis.incrbySync(key, amount));
    return this;
  }

  del(...keys: string[]) {
    this.ops.push(() => {
      for (const key of keys) this.redis.delSync(key);
    });
    return this;
  }

  pexpire(key: string, ttlMs: number) {
    this.ops.push(() => this.redis.pexpireSync(key, ttlMs));
    return this;
  }

  async exec() {
    for (const op of this.ops) op();
    return [];
  }
}

class FakeRedis {
  strings = new Map<string, string>();
  hashes = new Map<string, Map<string, string>>();
  zsets = new Map<string, Map<string, number>>();
  expiries = new Map<string, number>();

  pipeline() {
    return new FakePipeline(this);
  }

  async set(key: string, value: string, ...args: any[]) {
    if (args.includes('NX') && this.strings.has(key)) return null;
    this.strings.set(key, value);
    const pxIndex = args.indexOf('PX');
    if (pxIndex >= 0 && typeof args[pxIndex + 1] === 'number') {
      this.pexpireSync(key, args[pxIndex + 1]);
    }
    return 'OK';
  }

  async get(key: string) {
    return this.strings.get(key) ?? null;
  }

  async del(...keys: string[]) {
    let deleted = 0;
    for (const key of keys) deleted += this.delSync(key);
    return deleted;
  }

  async hget(key: string, field: string) {
    return this.hashes.get(key)?.get(field) ?? null;
  }

  async zadd(key: string, score: number, value: string) {
    this.zaddSync(key, score, value);
    return 1;
  }

  async zrange(key: string) {
    return [...(this.zsets.get(key)?.entries() ?? [])]
      .sort((a, b) => a[1] - b[1])
      .map(([value]) => value);
  }

  async scan(cursor: string, _match: string, pattern: string) {
    const prefix = pattern.replace('*', '');
    return [
      '0',
      cursor === '0'
        ? [...this.strings.keys()].filter((key) => key.startsWith(prefix))
        : [],
    ];
  }

  async eval(lua: string, keyCount: number, ...args: any[]) {
    const keys = args.slice(0, keyCount) as string[];
    const argv = args.slice(keyCount);

    if (lua.includes('local returnValue = tonumber(ARGV[3])')) {
      const [lruKey, sizesKey, totalKey, dataKey, registryKey] = keys;
      const ttlMs = Number(argv[0]);
      const hasRegistry = Number(argv[1]) === 1;
      const returnValue = Number(argv[2]) === 1;
      let result: string | null = null;
      if (returnValue) {
        const current = this.strings.get(dataKey) ?? null;
        if (current !== null) {
          this.delSync(dataKey);
        }
        result = current;
      } else {
        this.delSync(dataKey);
      }
      if (hasRegistry && registryKey) {
        this.hdelSync(registryKey, dataKey);
      }
      let totalDelta = 0;
      let touched = false;
      const rawSize = this.hashes.get(sizesKey)?.get(dataKey);
      if (rawSize !== undefined) {
        totalDelta += Number(rawSize) || 0;
        this.hdelSync(sizesKey, dataKey);
        this.zremSync(lruKey, dataKey);
        touched = true;
      } else if (this.zsets.get(lruKey)?.delete(dataKey)) {
        touched = true;
      }
      if (touched) {
        let total = Number(this.strings.get(totalKey) ?? 0) - totalDelta;
        if (total < 0 || (this.zsets.get(lruKey)?.size ?? 0) === 0) total = 0;
        this.strings.set(totalKey, String(total));
        this.pexpireSync(lruKey, ttlMs);
        this.pexpireSync(sizesKey, ttlMs);
        this.pexpireSync(totalKey, ttlMs);
      }
      return returnValue ? result : 1;
    }

    if (lua.includes('local current = redis.call("get", dataKey)')) {
      const [lruKey, sizesKey, totalKey, dataKey] = keys;
      const nowMs = Number(argv[0]);
      const ttlMs = Number(argv[1]);
      const touchMeta = Number(argv[2]) === 1;
      const current = this.strings.get(dataKey) ?? null;
      if (current === null) {
        let totalDelta = 0;
        let touched = false;
        const rawSize = this.hashes.get(sizesKey)?.get(dataKey);
        if (rawSize !== undefined) {
          totalDelta += Number(rawSize) || 0;
          this.hdelSync(sizesKey, dataKey);
          this.zremSync(lruKey, dataKey);
          touched = true;
        } else if (this.zsets.get(lruKey)?.delete(dataKey)) {
          touched = true;
        }
        if (touched) {
          let total = Number(this.strings.get(totalKey) ?? 0) - totalDelta;
          if (total < 0 || (this.zsets.get(lruKey)?.size ?? 0) === 0) total = 0;
          this.strings.set(totalKey, String(total));
          this.pexpireSync(lruKey, ttlMs);
          this.pexpireSync(sizesKey, ttlMs);
          this.pexpireSync(totalKey, ttlMs);
        }
        return false;
      }
      this.zaddSync(lruKey, nowMs, dataKey);
      if (touchMeta) {
        this.pexpireSync(lruKey, ttlMs);
        this.pexpireSync(sizesKey, ttlMs);
        this.pexpireSync(totalKey, ttlMs);
      }
      return current;
    }

    if (lua.includes('local serializedValue = ARGV[7]')) {
      const [lruKey, sizesKey, totalKey, dataKey, registryKey] = keys;
      const nowMs = Number(argv[0]);
      const ttlMs = Number(argv[1]);
      const limitBytes = Number(argv[2]) || 0;
      const sweepCount = Number(argv[3]) || 16;
      const forceReconcile = Number(argv[4]) || 0;
      const newSize = Number(argv[5]) || 0;
      const serializedValue = String(argv[6]);
      const keyTtlMs = Number(argv[7]) || ttlMs;
      const manageMode = Number(argv[8]) || 0;

      await this.set(dataKey, serializedValue, 'PX', keyTtlMs);
      if (registryKey) {
        if (manageMode === 1) {
          this.hsetSync(registryKey, dataKey, '1');
          this.pexpireSync(registryKey, ttlMs);
        } else if (manageMode === 2) {
          this.hdelSync(registryKey, dataKey);
        }
      }

      let total = Number(this.strings.get(totalKey) ?? 0);
      const oldSize = Number(this.hashes.get(sizesKey)?.get(dataKey) ?? 0);
      this.hsetSync(sizesKey, dataKey, String(newSize));
      this.zaddSync(lruKey, nowMs, dataKey);
      total += newSize - oldSize;

      if (
        forceReconcile === 1 ||
        total < newSize ||
        (total <= newSize && (this.hashes.get(sizesKey)?.size ?? 0) > 1)
      ) {
        total = [...(this.hashes.get(sizesKey)?.values() ?? [])].reduce(
          (sum, val) => sum + (Number(val) || 0),
          0,
        );
      }

      if (sweepCount > 0) {
        const candidates = (await this.zrange(lruKey)).slice(0, sweepCount);
        for (const k of candidates) {
          if (k !== dataKey && !this.strings.has(k)) {
            const expiredSize = Number(this.hashes.get(sizesKey)?.get(k) ?? 0);
            this.hdelSync(sizesKey, k);
            this.zremSync(lruKey, k);
            total -= expiredSize;
          }
        }
      }

      if (total < 0) total = 0;

      if (limitBytes > 0 && total > limitBytes) {
        let steps = 0;
        while (total > limitBytes && steps < 1024) {
          steps++;
          const window = (await this.zrange(lruKey)).slice(0, 2);
          if (window.length === 0) break;
          let victim = window.find((k) => k !== dataKey);
          if (!victim) {
            total = [...(this.hashes.get(sizesKey)?.values() ?? [])].reduce(
              (sum, val) => sum + (Number(val) || 0),
              0,
            );
            if (total <= limitBytes) break;
            victim = window[0];
          }
          const victimSize = Number(this.hashes.get(sizesKey)?.get(victim) ?? 0);
          this.delSync(victim);
          this.hdelSync(sizesKey, victim);
          this.zremSync(lruKey, victim);
          total = Math.max(0, total - victimSize);
        }
      }

      if ((this.zsets.get(lruKey)?.size ?? 0) === 0) total = 0;
      this.strings.set(totalKey, String(total));
      this.pexpireSync(lruKey, ttlMs);
      this.pexpireSync(sizesKey, ttlMs);
      this.pexpireSync(totalKey, ttlMs);
      return total;
    }

    if (lua.includes('local sweepCount')) {
      const [lruKey, sizesKey, totalKey, ...writtenKeys] = keys;
      const nowMs = Number(argv[0]);
      const ttlMs = Number(argv[1]);
      const limitBytes = Number(argv[2]) || 0;
      const sweepCount = Number(argv[3]) || 16;
      const forceReconcile = Number(argv[4]) || 0;
      let total = Number(this.strings.get(totalKey) ?? 0);
      const writtenSet = new Set<string>();
      let writtenSum = 0;

      for (let i = 0; i < writtenKeys.length; i++) {
        const k = writtenKeys[i];
        const newSize = Number(argv[5 + i]) || 0;
        const oldSize = Number(this.hashes.get(sizesKey)?.get(k) ?? 0);
        this.hsetSync(sizesKey, k, String(newSize));
        this.zaddSync(lruKey, nowMs, k);
        total += newSize - oldSize;
        writtenSet.add(k);
        writtenSum += newSize;
      }

      if (
        forceReconcile === 1 ||
        total < writtenSum ||
        (total <= writtenSum &&
          (this.hashes.get(sizesKey)?.size ?? 0) > writtenKeys.length)
      ) {
        total = [...(this.hashes.get(sizesKey)?.values() ?? [])].reduce(
          (sum, val) => sum + (Number(val) || 0),
          0,
        );
      }

      if (sweepCount > 0) {
        const candidates = (await this.zrange(lruKey)).slice(0, sweepCount);
        for (const k of candidates) {
          if (!writtenSet.has(k) && !this.strings.has(k)) {
            const oldSize = Number(this.hashes.get(sizesKey)?.get(k) ?? 0);
            this.hdelSync(sizesKey, k);
            this.zremSync(lruKey, k);
            total -= oldSize;
          }
        }
      }

      if (total < 0) total = 0;

      if (limitBytes > 0 && total > limitBytes) {
        let steps = 0;
        while (total > limitBytes && steps < 1024) {
          steps++;
          const window = (await this.zrange(lruKey)).slice(
            0,
            writtenKeys.length + 1,
          );
          if (window.length === 0) break;
          let victim = window.find((k) => !writtenSet.has(k));
          if (!victim) {
            total = [...(this.hashes.get(sizesKey)?.values() ?? [])].reduce(
              (sum, val) => sum + (Number(val) || 0),
              0,
            );
            if (total <= limitBytes) break;
            victim = window[0];
          }
          const oldSize = Number(this.hashes.get(sizesKey)?.get(victim) ?? 0);
          this.delSync(victim);
          this.hdelSync(sizesKey, victim);
          this.zremSync(lruKey, victim);
          total = Math.max(0, total - oldSize);
        }
      }

      if ((this.zsets.get(lruKey)?.size ?? 0) === 0) total = 0;
      this.strings.set(totalKey, String(total));
      this.pexpireSync(lruKey, ttlMs);
      this.pexpireSync(sizesKey, ttlMs);
      this.pexpireSync(totalKey, ttlMs);
      return total;
    }

    if (lua.includes('local lruKey = KEYS[1]')) {
      const [lruKey, sizesKey, totalKey, ...removedKeys] = keys;
      const ttlMs = Number(argv[0]);
      let totalDelta = 0;
      let touched = false;
      for (const k of removedKeys) {
        const rawSize = this.hashes.get(sizesKey)?.get(k);
        if (rawSize !== undefined) {
          totalDelta += Number(rawSize) || 0;
          this.hdelSync(sizesKey, k);
          this.zremSync(lruKey, k);
          touched = true;
        } else if (this.zsets.get(lruKey)?.delete(k)) {
          touched = true;
        }
      }
      if (!touched) {
        return Number(this.strings.get(totalKey) ?? 0);
      }
      let total = Number(this.strings.get(totalKey) ?? 0) - totalDelta;
      if (total < 0 || (this.zsets.get(lruKey)?.size ?? 0) === 0) total = 0;
      this.strings.set(totalKey, String(total));
      this.pexpireSync(lruKey, ttlMs);
      this.pexpireSync(sizesKey, ttlMs);
      this.pexpireSync(totalKey, ttlMs);
      return total;
    }

    const key = keys[0];
    const expected = argv[0];
    if (this.strings.get(key) !== expected) return 0;
    return this.delSync(key);
  }

  delSync(key: string) {
    const existed =
      this.strings.delete(key) ||
      this.hashes.delete(key) ||
      this.zsets.delete(key);
    return existed ? 1 : 0;
  }

  hsetSync(key: string, field: string, value: string) {
    const hash = this.hashes.get(key) ?? new Map<string, string>();
    hash.set(field, value);
    this.hashes.set(key, hash);
  }

  hdelSync(key: string, field: string) {
    this.hashes.get(key)?.delete(field);
  }

  zaddSync(key: string, score: number, value: string) {
    const zset = this.zsets.get(key) ?? new Map<string, number>();
    zset.set(value, score);
    this.zsets.set(key, zset);
  }

  zremSync(key: string, value: string) {
    this.zsets.get(key)?.delete(value);
  }

  incrbySync(key: string, amount: number) {
    const next = Number(this.strings.get(key) ?? 0) + amount;
    this.strings.set(key, String(next));
  }

  pexpireSync(key: string, ttlMs: number) {
    if (this.strings.has(key) || this.hashes.has(key) || this.zsets.has(key)) {
      this.expiries.set(key, ttlMs);
    }
  }
}

function makeService(limitMb: number, maxValueBytes = 0) {
  const redis = new FakeRedis();
  return {
    redis,
    service: new RedisCacheService({
      redis: redis as any,
      envService: {
        get: (key: string) => {
          if (key === 'NODE_NAME') return 'app-a';
          return undefined;
        },
      } as any,
      runtimeNamespaceLifecycleService: {
        getKeyTtlMs: () => 5000,
        registerManagedKey: async () => {},
        unregisterManagedKey: async () => {},
      } as any,
      policy: {
        keyPrefix: 'user_cache:',
        requireNamespace: true,
        quota: {
          limitBytes: limitMb * 1024 * 1024,
          maxValueBytes,
        },
        clearAllMode: 'prefix',
      },
    }),
  };
}

describe('RedisCacheService — user cache policy', () => {
  it('stores $cache keys under the user_cache namespace', async () => {
    const { redis, service } = makeService(1);

    await service.set('feature', { enabled: true }, 1000);

    expect(redis.strings.get('app-a:user_cache:feature')).toBe(
      '{"enabled":true}',
    );
    expect(redis.expiries.get('app-a:user_cache:feature')).toBe(1000);
    expect(await service.get('feature')).toEqual({ enabled: true });
  });

  it('stores zero-ttl values and user cache metadata with lifecycle ttl', async () => {
    const { redis, service } = makeService(1);

    await service.set('feature', { enabled: true }, 0);

    expect(redis.expiries.get('app-a:user_cache:feature')).toBe(5000);
    expect(redis.expiries.get('app-a:user_cache_meta:lru')).toBe(5000);
    expect(redis.expiries.get('app-a:user_cache_meta:sizes')).toBe(5000);
    expect(redis.expiries.get('app-a:user_cache_meta:total_bytes')).toBe(5000);
  });

  it('repairs lifecycle ttl when untracking stale user cache metadata', async () => {
    const { redis, service } = makeService(1);
    const key = 'app-a:user_cache:ghost';

    redis.hsetSync('app-a:user_cache_meta:sizes', key, '4');
    redis.zaddSync('app-a:user_cache_meta:lru', 1, key);
    redis.strings.set('app-a:user_cache_meta:total_bytes', '4');

    await service.deleteKey('ghost');

    expect(redis.expiries.get('app-a:user_cache_meta:lru')).toBe(5000);
    expect(redis.expiries.get('app-a:user_cache_meta:sizes')).toBe(5000);
    expect(redis.expiries.get('app-a:user_cache_meta:total_bytes')).toBe(5000);
  });

  it('evicts least recently used keys when the user cache quota is exceeded', async () => {
    const { redis, service } = makeService(0.000015);

    await service.set('old', '1234567890', 0);
    await service.set('new', '1234567890', 0);

    expect(redis.strings.has('app-a:user_cache:old')).toBe(false);
    expect(redis.strings.get('app-a:user_cache:new')).toBe('1234567890');
  });

  it('rejects a single value larger than the configured cache value limit', async () => {
    const { service } = makeService(1, 4);

    await expect(service.set('too-big', '12345', 0)).rejects.toThrow(
      'REDIS_USER_CACHE_MAX_VALUE_BYTES',
    );
  });

  it('stores locks outside the user-cache data and LRU namespaces', async () => {
    const { redis, service } = makeService(1);

    expect(await service.acquire('lock', 'a', 1000)).toBe(true);
    expect(await service.acquire('lock', 'b', 1000)).toBe(false);
    expect(redis.strings.get('app-a:user_cache_lock:lock')).toBe('a');
    expect(redis.expiries.get('app-a:user_cache_lock:lock')).toBe(1000);
    expect(redis.strings.has('app-a:user_cache:lock')).toBe(false);
    expect(
      redis.hashes
        .get('app-a:user_cache_meta:sizes')
        ?.has('app-a:user_cache_lock:lock') ?? false,
    ).toBe(false);
    expect(await service.get('lock')).toBeNull();
    expect(await service.release('lock', 'a')).toBe(true);
    expect(redis.strings.has('app-a:user_cache_lock:lock')).toBe(false);
  });

  it('acquires zero-ttl locks with lifecycle ttl', async () => {
    const { redis, service } = makeService(1);

    expect(await service.acquire('lock', 'a', 0)).toBe(true);

    expect(redis.expiries.get('app-a:user_cache_lock:lock')).toBe(5000);
  });

  it('sweeps TTL-expired ghost entries out of lru/sizes and heals drifted total_bytes', async () => {
    const { redis, service } = makeService(0.00002); // ~20 bytes
    const expiredKey = 'app-a:user_cache:expired-ghost';

    // Simulate expired key still lingering in metadata + drifted negative/low total_bytes
    redis.hsetSync('app-a:user_cache_meta:sizes', expiredKey, '12');
    redis.zaddSync('app-a:user_cache_meta:lru', 1, expiredKey);
    redis.strings.set('app-a:user_cache_meta:total_bytes', '0');

    await service.set('fresh', '1234567890', 1000);

    expect(
      redis.hashes.get('app-a:user_cache_meta:sizes')?.has(expiredKey),
    ).toBe(false);
    expect(redis.zsets.get('app-a:user_cache_meta:lru')?.has(expiredKey)).toBe(
      false,
    );
    expect(redis.strings.get('app-a:user_cache_meta:total_bytes')).toBe('10');
  });

  it('evicts existing keys cleanly when pre-existing total_bytes had drifted below actual sizes', async () => {
    const { redis, service } = makeService(0.000015); // ~15 bytes

    await service.set('first', '1234567890', 1000);
    // Simulate legacy drift where total_bytes was undercounted
    redis.strings.set('app-a:user_cache_meta:total_bytes', '0');

    await service.set('second', '1234567890', 1000);

    expect(redis.strings.has('app-a:user_cache:first')).toBe(false);
    expect(redis.strings.get('app-a:user_cache:second')).toBe('1234567890');
    expect(redis.strings.get('app-a:user_cache_meta:total_bytes')).toBe('10');
  });

  it('skips quota metadata writes on cache miss for untracked keys and throttles metadata pexpire on repeated hits', async () => {
    const { redis, service } = makeService(1);
    const origSet = redis.set.bind(redis);
    let pexpireCalls = 0;
    const origPexpire = redis.pexpireSync.bind(redis);
    redis.pexpireSync = (key: string, ttlMs: number) => {
      pexpireCalls++;
      origPexpire(key, ttlMs);
    };

    expect(await service.get('never-existed')).toBeNull();
    expect(redis.strings.has('app-a:user_cache_meta:total_bytes')).toBe(false);
    expect(pexpireCalls).toBe(0);

    await origSet('app-a:user_cache:hot', '"v"', 'PX', 60_000);
    await service.set('hot', 'v', 60_000);
    pexpireCalls = 0;

    await service.get('hot');
    await service.get('hot');
    await service.get('hot');
    expect(pexpireCalls).toBe(0);
  });

  it('executes quota set, get, deleteKey, and getAndDelete in a single Redis round-trip each', async () => {
    const { redis, service } = makeService(1);
    let evalCalls = 0;
    const origEval = redis.eval.bind(redis);
    redis.eval = async (...args: any[]) => {
      evalCalls++;
      return origEval(args[0], args[1], ...args.slice(2));
    };

    await service.set('k1', { ok: 1 }, 60_000);
    expect(evalCalls).toBe(1);

    expect(await service.get('k1')).toEqual({ ok: 1 });
    expect(evalCalls).toBe(2);

    expect(await service.getAndDelete('k1')).toEqual({ ok: 1 });
    expect(evalCalls).toBe(3);

    await service.set('k2', { ok: 2 }, 60_000);
    await service.deleteKey('k2');
    expect(evalCalls).toBe(5);
  });
});
