import { Redis } from 'ioredis';
import type { EnvService } from '../../../shared/services';
import type {
  CacheSetEntry,
  ICache,
} from '../../../domain/shared/interfaces/cache.interface';
import type { RuntimeNamespaceLifecycleService } from './runtime-namespace-lifecycle.service';
import type { RedisCachePolicy } from '../types/redis-cache-policy.types';

const QUOTA_EXPIRED_SWEEP_BATCH = 16;
const QUOTA_RECONCILE_SWEEP_BATCH = 256;
const QUOTA_RECONCILE_INTERVAL_MS = 60_000;

const QUOTA_TRACK_AND_EVICT_LUA = `
  local lruKey = KEYS[1]
  local sizesKey = KEYS[2]
  local totalKey = KEYS[3]
  local nowMs = tonumber(ARGV[1])
  local ttlMs = tonumber(ARGV[2])
  local limitBytes = tonumber(ARGV[3]) or 0
  local sweepCount = tonumber(ARGV[4]) or 16
  local forceReconcile = tonumber(ARGV[5]) or 0
  local total = tonumber(redis.call("get", totalKey)) or 0
  local writtenSet = {}
  local writtenSum = 0
  local writtenCount = #KEYS - 3

  for i = 4, #KEYS do
    local k = KEYS[i]
    local newSize = tonumber(ARGV[i + 2]) or 0
    local oldSize = tonumber(redis.call("hget", sizesKey, k)) or 0
    redis.call("hset", sizesKey, k, newSize)
    redis.call("zadd", lruKey, nowMs, k)
    total = total + (newSize - oldSize)
    writtenSet[k] = true
    writtenSum = writtenSum + newSize
  end

  if forceReconcile == 1 or total < writtenSum or (total <= writtenSum and redis.call("hlen", sizesKey) > writtenCount) then
    local vals = redis.call("hvals", sizesKey)
    local recomputed = 0
    for i = 1, #vals do
      recomputed = recomputed + (tonumber(vals[i]) or 0)
    end
    total = recomputed
  end

  if sweepCount > 0 then
    local candidates = redis.call("zrange", lruKey, 0, sweepCount - 1)
    for i = 1, #candidates do
      local k = candidates[i]
      if not writtenSet[k] and redis.call("exists", k) == 0 then
        local oldSize = tonumber(redis.call("hget", sizesKey, k)) or 0
        redis.call("hdel", sizesKey, k)
        redis.call("zrem", lruKey, k)
        total = total - oldSize
      end
    end
  end

  if total < 0 then total = 0 end

  if limitBytes > 0 and total > limitBytes then
    local steps = 0
    while total > limitBytes and steps < 1024 do
      steps = steps + 1
      local window = redis.call("zrange", lruKey, 0, writtenCount)
      if #window == 0 then break end
      local victim = nil
      for i = 1, #window do
        if not writtenSet[window[i]] then
          victim = window[i]
          break
        end
      end
      if not victim then
        local vals = redis.call("hvals", sizesKey)
        local recomputed = 0
        for i = 1, #vals do
          recomputed = recomputed + (tonumber(vals[i]) or 0)
        end
        total = recomputed
        if total <= limitBytes then break end
        victim = window[1]
      end
      local oldSize = tonumber(redis.call("hget", sizesKey, victim)) or 0
      redis.call("del", victim)
      redis.call("hdel", sizesKey, victim)
      redis.call("zrem", lruKey, victim)
      total = total - oldSize
      if total < 0 then total = 0 end
    end
  end

  if redis.call("zcard", lruKey) == 0 then total = 0 end
  redis.call("set", totalKey, total)
  redis.call("pexpire", lruKey, ttlMs)
  redis.call("pexpire", sizesKey, ttlMs)
  redis.call("pexpire", totalKey, ttlMs)
  return total`;

const QUOTA_UNTRACK_LUA = `
  local lruKey = KEYS[1]
  local sizesKey = KEYS[2]
  local totalKey = KEYS[3]
  local ttlMs = tonumber(ARGV[1])
  local totalDelta = 0
  local touched = false

  for i = 4, #KEYS do
    local k = KEYS[i]
    local rawSize = redis.call("hget", sizesKey, k)
    if rawSize then
      totalDelta = totalDelta + (tonumber(rawSize) or 0)
      redis.call("hdel", sizesKey, k)
      redis.call("zrem", lruKey, k)
      touched = true
    elseif redis.call("zrem", lruKey, k) > 0 then
      touched = true
    end
  end

  if not touched then
    return tonumber(redis.call("get", totalKey)) or 0
  end

  local total = (tonumber(redis.call("get", totalKey)) or 0) - totalDelta
  if total < 0 or redis.call("zcard", lruKey) == 0 then
    total = 0
  end
  redis.call("set", totalKey, total)
  redis.call("pexpire", lruKey, ttlMs)
  redis.call("pexpire", sizesKey, ttlMs)
  redis.call("pexpire", totalKey, ttlMs)
  return total`;

export class RedisCacheService implements ICache {
  private readonly redis: Redis;
  private readonly namespace: string | null;
  private readonly policy: RedisCachePolicy;
  private readonly runtimeNamespaceLifecycleService:
    RuntimeNamespaceLifecycleService | undefined;
  private lastQuotaReconcileAt = 0;
  private lastMetaTouchAt = 0;

  constructor(deps: {
    redis: Redis;
    envService: EnvService;
    runtimeNamespaceLifecycleService?: RuntimeNamespaceLifecycleService;
    policy: RedisCachePolicy;
  }) {
    this.redis = deps.redis;
    if (!this.redis) {
      throw new Error(
        'Redis connection not available - RedisCacheService cannot initialize',
      );
    }
    this.policy = deps.policy;
    this.runtimeNamespaceLifecycleService =
      deps.runtimeNamespaceLifecycleService;
    const nodeName = deps.envService.get('NODE_NAME') || '';
    this.namespace =
      nodeName || (deps.policy.requireNamespace ? 'enfyra' : null);
  }

  getQuota(): { limitBytes: number; maxValueBytes: number } | null {
    return this.policy.quota ?? null;
  }

  async acquire(key: string, value: unknown, ttlMs: number): Promise<boolean> {
    const decoratedKey = this.decorateLockKey(key);
    const result = await this.redis.set(
      decoratedKey,
      this.serialize(value),
      'PX',
      ttlMs > 0 ? ttlMs : this.lifecycleTtlMs(),
      'NX',
    );
    return result === 'OK';
  }

  async renew(key: string, value: unknown, ttlMs: number): Promise<boolean> {
    const decoratedKey = this.decorateLockKey(key);
    const lua = `
      if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("pexpire", KEYS[1], ARGV[2])
      else
        return 0
      end`;
    try {
      const renewed = await this.redis.eval(
        lua,
        1,
        decoratedKey,
        this.serialize(value),
        ttlMs > 0 ? ttlMs : this.lifecycleTtlMs(),
      );
      return renewed === 1;
    } catch {
      return false;
    }
  }

  async release(key: string, value: unknown): Promise<boolean> {
    const decoratedKey = this.decorateLockKey(key);
    const serializedValue = this.serialize(value);
    const lua = `
      if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("del", KEYS[1])
      else
        return 0
      end`;
    try {
      const deleted = await this.redis.eval(
        lua,
        1,
        decoratedKey,
        serializedValue,
      );
      return deleted === 1;
    } catch {
      return false;
    }
  }

  get<T = unknown>(key: string): Promise<T | null>;
  async get(key: string): Promise<unknown> {
    const decoratedKey = this.decorateKey(key);
    const current = await this.redis.get(decoratedKey);
    if (this.policy.quota) {
      if (current === null) {
        await this.untrack(decoratedKey);
        return null;
      }
      await this.touch(decoratedKey);
    }
    return this.deserialize(current);
  }

  async set<T = unknown>(key: string, value: T, ttlMs?: number): Promise<void> {
    const decoratedKey = this.decorateKey(key);
    const serializedValue = this.serialize(value);
    const size = this.valueSize(serializedValue);
    if (this.policy.quota) {
      this.assertValueSize(size);
      this.assertFitsLimit(size);
    }
    const usesLifecycleTtl = !ttlMs || ttlMs <= 0;
    await this.redis.set(
      decoratedKey,
      serializedValue,
      'PX',
      usesLifecycleTtl ? this.lifecycleTtlMs() : ttlMs,
    );
    if (usesLifecycleTtl) {
      await this.runtimeNamespaceLifecycleService?.registerManagedKey(
        decoratedKey,
      );
    } else {
      await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
        decoratedKey,
      );
    }
    if (this.policy.quota) {
      await this.trackAndEvict([{ key: decoratedKey, size }]);
    }
  }

  async setManyIfKeyAbsent(
    guardKey: string,
    entries: CacheSetEntry[],
  ): Promise<boolean> {
    if (entries.length === 0) return true;

    const writes = entries.map((entry) => ({
      decoratedKey: this.decorateKey(entry.key),
      serializedValue: this.serialize(entry.value),
      ttlMs: entry.ttlMs > 0 ? entry.ttlMs : this.lifecycleTtlMs(),
    }));
    if (this.policy.quota) {
      for (const write of writes) {
        const size = this.valueSize(write.serializedValue);
        this.assertValueSize(size);
        this.assertFitsLimit(size);
      }
    }

    const lua = `
      if redis.call("exists", KEYS[1]) == 1 then
        return 0
      end
      for index = 2, #KEYS do
        local offset = (index - 2) * 2
        redis.call("set", KEYS[index], ARGV[offset + 1], "PX", ARGV[offset + 2])
      end
      return 1`;
    const result = await this.redis.eval(
      lua,
      writes.length + 1,
      this.decorateKey(guardKey),
      ...writes.flatMap((write) => [write.decoratedKey]),
      ...writes.flatMap((write) => [write.serializedValue, write.ttlMs]),
    );
    if (result !== 1) return false;

    for (const write of writes) {
      await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
        write.decoratedKey,
      );
    }
    if (this.policy.quota) {
      await this.trackAndEvict(
        writes.map((write) => ({
          key: write.decoratedKey,
          size: this.valueSize(write.serializedValue),
        })),
      );
    }
    return true;
  }

  async setManyAndDelete(
    entries: CacheSetEntry[],
    keysToDelete: string[],
  ): Promise<void> {
    const writes = entries.map((entry) => ({
      decoratedKey: this.decorateKey(entry.key),
      serializedValue: this.serialize(entry.value),
      ttlMs: entry.ttlMs > 0 ? entry.ttlMs : this.lifecycleTtlMs(),
    }));
    if (this.policy.quota) {
      for (const write of writes) {
        const size = this.valueSize(write.serializedValue);
        this.assertValueSize(size);
        this.assertFitsLimit(size);
      }
    }

    const deletedKeys = keysToDelete.map((key) => this.decorateKey(key));
    const lua = `
      local entryCount = tonumber(ARGV[1])
      for index = 1, entryCount do
        local offset = 2 + (index - 1) * 2
        redis.call("set", KEYS[index], ARGV[offset], "PX", ARGV[offset + 1])
      end
      for index = entryCount + 1, #KEYS do
        redis.call("del", KEYS[index])
      end`;
    await this.redis.eval(
      lua,
      writes.length + deletedKeys.length,
      ...writes.map((write) => write.decoratedKey),
      ...deletedKeys,
      writes.length,
      ...writes.flatMap((write) => [write.serializedValue, write.ttlMs]),
    );

    for (const write of writes) {
      await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
        write.decoratedKey,
      );
    }
    for (const key of deletedKeys) {
      await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(key);
    }
    if (this.policy.quota) {
      if (deletedKeys.length > 0) await this.untrackMany(deletedKeys);
      if (writes.length > 0) {
        await this.trackAndEvict(
          writes.map((write) => ({
            key: write.decoratedKey,
            size: this.valueSize(write.serializedValue),
          })),
        );
      }
    }
  }

  async compareAndSet<T = unknown>(
    key: string,
    expectedValue: T,
    value: T,
    ttlMs: number,
  ): Promise<boolean> {
    const decoratedKey = this.decorateKey(key);
    const serializedValue = this.serialize(value);
    const size = this.valueSize(serializedValue);
    if (this.policy.quota) {
      this.assertValueSize(size);
      this.assertFitsLimit(size);
    }
    const lua = `
      if redis.call("get", KEYS[1]) ~= ARGV[1] then
        return 0
      end
      redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[3])
      return 1`;
    const result = await this.redis.eval(
      lua,
      1,
      decoratedKey,
      this.serialize(expectedValue),
      serializedValue,
      ttlMs > 0 ? ttlMs : this.lifecycleTtlMs(),
    );
    if (result === 1 && this.policy.quota) {
      await this.trackAndEvict([{ key: decoratedKey, size }]);
    }
    return result === 1;
  }

  async exists(key: string, value: unknown): Promise<boolean> {
    const decoratedKey = this.decorateKey(key);
    const current = await this.redis.get(decoratedKey);
    if (this.policy.quota) {
      if (current === null) {
        await this.untrack(decoratedKey);
        return false;
      }
      await this.touch(decoratedKey);
    }
    const parsed = this.deserialize(current);
    const checkValue = this.deserialize(this.serialize(value));
    return JSON.stringify(parsed) === JSON.stringify(checkValue);
  }

  async deleteKey(key: string): Promise<void> {
    const decoratedKey = this.decorateKey(key);
    await this.redis.del(decoratedKey);
    await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
      decoratedKey,
    );
    if (this.policy.quota) await this.untrack(decoratedKey);
  }

  /**
   * `GETDEL` is one atomic server-side operation, so two concurrent callers can
   * never both receive the same value. A read-then-delete pair would let both
   * requests observe the value before either deletion landed.
   */
  getAndDelete<T = unknown>(key: string): Promise<T | null>;
  async getAndDelete(key: string): Promise<unknown> {
    const decoratedKey = this.decorateKey(key);
    const current = await this.redis.getdel(decoratedKey);
    await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
      decoratedKey,
    );
    if (this.policy.quota) await this.untrack(decoratedKey);
    return this.deserialize(current);
  }

  async setNoExpire<T = unknown>(key: string, value: T): Promise<void> {
    await this.set(key, value, 0);
  }

  async clearAll(): Promise<void> {
    if (this.policy.clearAllMode === 'prefix') {
      let cursor = '0';
      do {
        const [nextCursor, keys] = await this.redis.scan(
          cursor,
          'MATCH',
          `${this.dataPrefix()}*`,
          'COUNT',
          100,
        );
        if (keys.length > 0) await this.redis.del(...keys);
        cursor = nextCursor;
      } while (cursor !== '0');
      await this.redis.del(this.lruKey(), this.sizesKey(), this.totalKey());
      return;
    }
    if (!this.namespace) {
      await this.redis.flushdb();
      return;
    }
    const pattern = `${this.namespace}:*`;
    const runtimeCachePrefix = `${this.namespace}:runtime_cache:`;
    let cursor = '0';
    do {
      const [nextCursor, keys] = await this.redis.scan(
        cursor,
        'MATCH',
        pattern,
        'COUNT',
        100,
      );
      const deletableKeys = keys.filter(
        (key) => !key.startsWith(runtimeCachePrefix),
      );
      if (deletableKeys.length > 0) {
        await this.redis.del(...deletableKeys);
      }
      cursor = nextCursor;
    } while (cursor !== '0');
  }

  private decorateKey(key: string): string {
    if (this.policy.quota) {
      if (!key || typeof key !== 'string')
        throw new Error('cache key is required');
      if (key.startsWith(this.dataPrefix())) return key;
      return `${this.dataPrefix()}${key}`;
    }
    if (!this.namespace) return key;
    return `${this.namespace}:${key}`;
  }

  private decorateLockKey(key: string): string {
    if (!this.policy.quota) return this.decorateKey(key);
    if (!key || typeof key !== 'string') {
      throw new Error('cache key is required');
    }
    const prefix = `${this.namespace}:${this.policy.keyPrefix.replace(/:$/, '')}_lock:`;
    return key.startsWith(prefix) ? key : `${prefix}${key}`;
  }

  private dataPrefix(): string {
    return `${this.namespace}:${this.policy.keyPrefix}`;
  }

  private metaPrefix(): string {
    return `${this.namespace}:${this.policy.keyPrefix.replace(/:$/, '')}_meta:`;
  }

  private lruKey(): string {
    return `${this.metaPrefix()}lru`;
  }

  private sizesKey(): string {
    return `${this.metaPrefix()}sizes`;
  }

  private totalKey(): string {
    return `${this.metaPrefix()}total_bytes`;
  }

  private serialize(value: unknown): string {
    return typeof value === 'string' ? value : JSON.stringify(value);
  }

  private deserialize(value: string | null): unknown {
    if (value === null) return null;
    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }

  private valueSize(value: string): number {
    return Buffer.byteLength(value);
  }

  private assertValueSize(size: number): void {
    const maxValueBytes = this.policy.quota?.maxValueBytes ?? 0;
    if (maxValueBytes > 0 && size > maxValueBytes) {
      throw new Error(
        `$cache value is ${size} bytes, above REDIS_USER_CACHE_MAX_VALUE_BYTES=${maxValueBytes}`,
      );
    }
  }

  private assertFitsLimit(size: number): void {
    const limitBytes = this.policy.quota?.limitBytes ?? 0;
    if (limitBytes > 0 && size > limitBytes) {
      throw new Error(
        `$cache value is ${size} bytes, above REDIS_USER_CACHE_LIMIT_MB capacity ${limitBytes} bytes`,
      );
    }
  }

  private async touch(key: string): Promise<void> {
    const now = Date.now();
    const ttlMs = this.lifecycleTtlMs();
    const touchMetaInterval = Math.min(30_000, Math.floor(ttlMs / 4));
    if (
      now - this.lastMetaTouchAt < touchMetaInterval &&
      typeof (this.redis as { zadd?: unknown }).zadd === 'function'
    ) {
      await this.redis.zadd(this.lruKey(), now, key);
      return;
    }
    this.lastMetaTouchAt = now;
    const pipeline = this.redisTransaction();
    pipeline.zadd(this.lruKey(), now, key);
    this.touchMetadataKeys(pipeline);
    await pipeline.exec();
  }

  private async trackAndEvict(
    entries: Array<{ key: string; size: number }>,
  ): Promise<void> {
    if (entries.length === 0) return;
    const limitBytes = this.policy.quota?.limitBytes ?? 0;
    const ttlMs = this.lifecycleTtlMs();
    const now = Date.now();
    this.lastMetaTouchAt = now;
    const shouldReconcile =
      now - this.lastQuotaReconcileAt >= QUOTA_RECONCILE_INTERVAL_MS;
    if (shouldReconcile) this.lastQuotaReconcileAt = now;
    await this.redis.eval(
      QUOTA_TRACK_AND_EVICT_LUA,
      3 + entries.length,
      this.lruKey(),
      this.sizesKey(),
      this.totalKey(),
      ...entries.map((entry) => entry.key),
      now,
      ttlMs,
      limitBytes,
      shouldReconcile ? QUOTA_RECONCILE_SWEEP_BATCH : QUOTA_EXPIRED_SWEEP_BATCH,
      shouldReconcile ? 1 : 0,
      ...entries.map((entry) => entry.size),
    );
  }

  private async untrack(key: string): Promise<void> {
    await this.untrackMany([key]);
  }

  private async untrackMany(keys: string[]): Promise<void> {
    if (keys.length === 0) return;
    const ttlMs = this.lifecycleTtlMs();
    await this.redis.eval(
      QUOTA_UNTRACK_LUA,
      3 + keys.length,
      this.lruKey(),
      this.sizesKey(),
      this.totalKey(),
      ...keys,
      ttlMs,
    );
  }

  private lifecycleTtlMs(): number {
    const ttlMs = this.runtimeNamespaceLifecycleService?.getKeyTtlMs();
    if (!ttlMs || ttlMs <= 0) {
      throw new Error('Runtime namespace lifecycle TTL is required');
    }
    return ttlMs;
  }

  private redisTransaction(): ReturnType<Redis['pipeline']> {
    const redis = this.redis as Redis & {
      multi?: () => ReturnType<Redis['pipeline']>;
    };
    return typeof redis.multi === 'function'
      ? redis.multi()
      : this.redis.pipeline();
  }

  private touchMetadataKeys(pipeline: ReturnType<Redis['pipeline']>): void {
    if (!this.runtimeNamespaceLifecycleService) {
      throw new Error('Runtime namespace lifecycle TTL is required');
    }
    const ttlMs = this.lifecycleTtlMs();
    pipeline.pexpire(this.lruKey(), ttlMs);
    pipeline.pexpire(this.sizesKey(), ttlMs);
    pipeline.pexpire(this.totalKey(), ttlMs);
  }
}
