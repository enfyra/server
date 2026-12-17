import { Redis } from 'ioredis';
import type { EnvService } from '../../../shared/services';
import type {
  CacheSetEntry,
  ICache,
} from '../../../domain/shared/interfaces/cache.interface';
import type { RuntimeNamespaceLifecycleService } from './runtime-namespace-lifecycle.service';
import type { RedisCachePolicy } from '../types/redis-cache-policy.types';
import { evalRedisScript } from '../utils/redis-eval-script.util';

const QUOTA_EXPIRED_SWEEP_BATCH = 16;
const QUOTA_RECONCILE_SWEEP_BATCH = 256;
const QUOTA_RECONCILE_INTERVAL_MS = 60_000;
const JSON_NUMBER_RE = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;

const LOCK_RENEW_LUA = `
  if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("pexpire", KEYS[1], ARGV[2])
  else
    return 0
  end`;

const LOCK_RELEASE_LUA = `
  if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
  else
    return 0
  end`;

const SET_MANY_IF_KEY_ABSENT_LUA = `
  if redis.call("exists", KEYS[1]) == 1 then
    return 0
  end
  for index = 2, #KEYS do
    local offset = (index - 2) * 2
    redis.call("set", KEYS[index], ARGV[offset + 1], "PX", ARGV[offset + 2])
  end
  return 1`;

const SET_MANY_AND_DELETE_LUA = `
  local entryCount = tonumber(ARGV[1])
  for index = 1, entryCount do
    local offset = 2 + (index - 1) * 2
    redis.call("set", KEYS[index], ARGV[offset], "PX", ARGV[offset + 1])
  end
  for index = entryCount + 1, #KEYS do
    redis.call("del", KEYS[index])
  end`;

const COMPARE_AND_SET_LUA = `
  if redis.call("get", KEYS[1]) ~= ARGV[1] then
    return 0
  end
  redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[3])
  return 1`;

const SYSTEM_SET_WITH_REGISTRY_LUA = `
  redis.call("set", KEYS[1], ARGV[1], "PX", tonumber(ARGV[2]))
  local manageMode = tonumber(ARGV[3]) or 0
  if manageMode == 1 then
    redis.call("hset", KEYS[2], KEYS[1], "1")
    redis.call("pexpire", KEYS[2], tonumber(ARGV[4]))
  elseif manageMode == 2 then
    redis.call("hdel", KEYS[2], KEYS[1])
  end
  return "OK"`;

const SYSTEM_DEL_WITH_REGISTRY_LUA = `
  redis.call("del", KEYS[1])
  redis.call("hdel", KEYS[2], KEYS[1])
  return 1`;

const SYSTEM_GETDEL_WITH_REGISTRY_LUA = `
  local current = redis.call("get", KEYS[1])
  if current then
    redis.call("del", KEYS[1])
  end
  redis.call("hdel", KEYS[2], KEYS[1])
  return current`;

const QUOTA_GET_LUA = `
  local lruKey = KEYS[1]
  local sizesKey = KEYS[2]
  local totalKey = KEYS[3]
  local dataKey = KEYS[4]
  local ttlMs = tonumber(ARGV[2])
  local current = redis.call("get", dataKey)
  if not current then
    local rawSize = redis.call("hget", sizesKey, dataKey)
    local totalDelta = 0
    local touched = false
    if rawSize then
      totalDelta = tonumber(rawSize) or 0
      redis.call("hdel", sizesKey, dataKey)
      redis.call("zrem", lruKey, dataKey)
      touched = true
    elseif redis.call("zrem", lruKey, dataKey) > 0 then
      touched = true
    end
    if touched then
      local total = (tonumber(redis.call("get", totalKey)) or 0) - totalDelta
      local metaTtl = math.max(ttlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))
      if total < 0 then
        total = 0
      end
      if redis.call("zcard", lruKey) == 0 then
        total = 0
        metaTtl = ttlMs
      end
      redis.call("set", totalKey, total)
      redis.call("pexpire", lruKey, metaTtl)
      redis.call("pexpire", sizesKey, metaTtl)
      redis.call("pexpire", totalKey, metaTtl)
    end
    return false
  end
  local nowMs = tonumber(ARGV[1])
  redis.call("zadd", lruKey, nowMs, dataKey)
  if tonumber(ARGV[3]) == 1 then
    local metaTtl = math.max(ttlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))
    redis.call("pexpire", lruKey, metaTtl)
    redis.call("pexpire", sizesKey, metaTtl)
    redis.call("pexpire", totalKey, metaTtl)
  end
  return current`;

const QUOTA_SET_LUA = `
  local lruKey = KEYS[1]
  local sizesKey = KEYS[2]
  local totalKey = KEYS[3]
  local dataKey = KEYS[4]
  local nowMs = tonumber(ARGV[1])
  local ttlMs = tonumber(ARGV[2])
  local limitBytes = tonumber(ARGV[3]) or 0
  local sweepCount = tonumber(ARGV[4]) or 16
  local forceReconcile = tonumber(ARGV[5]) or 0
  local newSize = tonumber(ARGV[6]) or 0
  local serializedValue = ARGV[7]
  local keyTtlMs = tonumber(ARGV[8]) or ttlMs
  local manageMode = tonumber(ARGV[9]) or 0

  redis.call("set", dataKey, serializedValue, "PX", keyTtlMs)
  if KEYS[5] then
    if manageMode == 1 then
      redis.call("hset", KEYS[5], dataKey, "1")
    elseif manageMode == 2 then
      redis.call("hdel", KEYS[5], dataKey)
    end
    redis.call("hset", KEYS[5], lruKey, "1")
    redis.call("hset", KEYS[5], sizesKey, "1")
    redis.call("hset", KEYS[5], totalKey, "1")
    redis.call("pexpire", KEYS[5], math.max(ttlMs, redis.call("pttl", KEYS[5])))
  end

  local total = tonumber(redis.call("get", totalKey)) or 0
  local oldSize = tonumber(redis.call("hget", sizesKey, dataKey)) or 0
  redis.call("hset", sizesKey, dataKey, newSize)
  redis.call("zadd", lruKey, nowMs, dataKey)
  total = total + (newSize - oldSize)

  if forceReconcile == 1 or total < newSize then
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
      if k ~= dataKey and redis.call("exists", k) == 0 then
        local expiredSize = tonumber(redis.call("hget", sizesKey, k)) or 0
        redis.call("hdel", sizesKey, k)
        redis.call("zrem", lruKey, k)
        if KEYS[5] then
          redis.call("hdel", KEYS[5], k)
        end
        total = total - expiredSize
      end
    end
  end

  if total < 0 then total = 0 end

  if limitBytes > 0 and total > limitBytes then
    local steps = 0
    while total > limitBytes and steps < 1024 do
      steps = steps + 1
      local window = redis.call("zrange", lruKey, 0, 1)
      if #window == 0 then break end
      local victim = nil
      for i = 1, #window do
        if window[i] ~= dataKey then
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
      local victimSize = tonumber(redis.call("hget", sizesKey, victim)) or 0
      redis.call("del", victim)
      redis.call("hdel", sizesKey, victim)
      redis.call("zrem", lruKey, victim)
      if KEYS[5] then
        redis.call("hdel", KEYS[5], victim)
      end
      total = total - victimSize
      if total < 0 then total = 0 end
    end
  end

  local metaTtl = math.max(ttlMs, keyTtlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))
  if redis.call("zcard", lruKey) == 0 then
    total = 0
    metaTtl = ttlMs
  end
  redis.call("set", totalKey, total)
  redis.call("pexpire", lruKey, metaTtl)
  redis.call("pexpire", sizesKey, metaTtl)
  redis.call("pexpire", totalKey, metaTtl)
  return total`;

const QUOTA_DELETE_LUA = `
  local lruKey = KEYS[1]
  local sizesKey = KEYS[2]
  local totalKey = KEYS[3]
  local dataKey = KEYS[4]
  local ttlMs = tonumber(ARGV[1])
  local hasRegistry = tonumber(ARGV[2]) or 0
  local returnValue = tonumber(ARGV[3]) or 0

  local result = nil
  if returnValue == 1 then
    local current = redis.call("get", dataKey)
    if current then
      redis.call("del", dataKey)
    end
    result = current
  else
    redis.call("del", dataKey)
  end

  if hasRegistry == 1 and KEYS[5] then
    redis.call("hdel", KEYS[5], dataKey)
  end

  local rawSize = redis.call("hget", sizesKey, dataKey)
  local totalDelta = 0
  local touched = false
  if rawSize then
    totalDelta = tonumber(rawSize) or 0
    redis.call("hdel", sizesKey, dataKey)
    redis.call("zrem", lruKey, dataKey)
    touched = true
  elseif redis.call("zrem", lruKey, dataKey) > 0 then
    touched = true
  end

  if touched then
    local total = (tonumber(redis.call("get", totalKey)) or 0) - totalDelta
    local metaTtl = math.max(ttlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))
    if total < 0 then
      total = 0
    end
    if redis.call("zcard", lruKey) == 0 then
      total = 0
      metaTtl = ttlMs
    end
    redis.call("set", totalKey, total)
    redis.call("pexpire", lruKey, metaTtl)
    redis.call("pexpire", sizesKey, metaTtl)
    redis.call("pexpire", totalKey, metaTtl)
  end

  if returnValue == 1 then
    return result
  end
  return 1`;

const QUOTA_TRACK_AND_EVICT_LUA = `
  local lruKey = KEYS[1]
  local sizesKey = KEYS[2]
  local totalKey = KEYS[3]
  local nowMs = tonumber(ARGV[1])
  local ttlMs = tonumber(ARGV[2])
  local limitBytes = tonumber(ARGV[3]) or 0
  local sweepCount = tonumber(ARGV[4]) or 16
  local forceReconcile = tonumber(ARGV[5]) or 0
  local hasRegistry = tonumber(ARGV[6]) or 0
  local maxEntryTtlMs = tonumber(ARGV[7]) or ttlMs
  local registryKey = hasRegistry == 1 and KEYS[4] or nil
  local firstDataKey = hasRegistry == 1 and 5 or 4
  local firstSizeArg = 8
  local total = tonumber(redis.call("get", totalKey)) or 0
  local writtenSet = {}
  local writtenSum = 0

  for i = firstDataKey, #KEYS do
    local k = KEYS[i]
    local newSize = tonumber(ARGV[firstSizeArg + (i - firstDataKey)]) or 0
    local oldSize = tonumber(redis.call("hget", sizesKey, k)) or 0
    redis.call("hset", sizesKey, k, newSize)
    redis.call("zadd", lruKey, nowMs, k)
    total = total + (newSize - oldSize)
    writtenSet[k] = true
    writtenSum = writtenSum + newSize
  end

  if forceReconcile == 1 or total < writtenSum then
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
        if registryKey then
          redis.call("hdel", registryKey, k)
        end
        total = total - oldSize
      end
    end
  end

  if total < 0 then total = 0 end

  if limitBytes > 0 and total > limitBytes then
    local writtenCount = #KEYS - (firstDataKey - 1)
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
      if registryKey then
        redis.call("hdel", registryKey, victim)
      end
      total = total - oldSize
      if total < 0 then total = 0 end
    end
  end

  if registryKey then
    redis.call("hset", registryKey, lruKey, "1")
    redis.call("hset", registryKey, sizesKey, "1")
    redis.call("hset", registryKey, totalKey, "1")
    redis.call("pexpire", registryKey, math.max(ttlMs, redis.call("pttl", registryKey)))
  end

  local metaTtl = math.max(ttlMs, maxEntryTtlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))
  if redis.call("zcard", lruKey) == 0 then
    total = 0
    metaTtl = ttlMs
  end
  redis.call("set", totalKey, total)
  redis.call("pexpire", lruKey, metaTtl)
  redis.call("pexpire", sizesKey, metaTtl)
  redis.call("pexpire", totalKey, metaTtl)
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
  local metaTtl = math.max(ttlMs, redis.call("pttl", lruKey), redis.call("pttl", sizesKey))
  if total < 0 then
    total = 0
  end
  if redis.call("zcard", lruKey) == 0 then
    total = 0
    metaTtl = ttlMs
  end
  redis.call("set", totalKey, total)
  redis.call("pexpire", lruKey, metaTtl)
  redis.call("pexpire", sizesKey, metaTtl)
  redis.call("pexpire", totalKey, metaTtl)
  return total`;

export class RedisCacheService implements ICache {
  private readonly redis: Redis;
  private readonly namespace: string | null;
  private readonly policy: RedisCachePolicy;
  private readonly runtimeNamespaceLifecycleService:
    | RuntimeNamespaceLifecycleService
    | undefined;
  private lastQuotaReconcileAt = 0;
  private lastMetaTouchAt = 0;
  private quotaMetaRegistered = false;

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
    try {
      const renewed = await evalRedisScript(
        this.redis,
        LOCK_RENEW_LUA,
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
    try {
      const deleted = await evalRedisScript(
        this.redis,
        LOCK_RELEASE_LUA,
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
    if (this.policy.quota) {
      const current = await this.quotaGetRaw(decoratedKey);
      return this.deserialize(current);
    }
    const current = await this.redis.get(decoratedKey);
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
    const resolvedTtlMs = usesLifecycleTtl ? this.lifecycleTtlMs() : ttlMs;
    const manageMode = usesLifecycleTtl ? 1 : 2;
    const registryKey = this.managedKeyRegistryKey();

    if (this.policy.quota) {
      const now = Date.now();
      const lifecycleTtl = this.lifecycleTtlMs();
      this.lastMetaTouchAt = now;
      const shouldReconcile =
        now - this.lastQuotaReconcileAt >= QUOTA_RECONCILE_INTERVAL_MS;
      if (shouldReconcile) this.lastQuotaReconcileAt = now;
      const limitBytes = this.policy.quota.limitBytes ?? 0;

      const keys = registryKey
        ? [this.lruKey(), this.sizesKey(), this.totalKey(), decoratedKey, registryKey]
        : [this.lruKey(), this.sizesKey(), this.totalKey(), decoratedKey];
      await evalRedisScript(
        this.redis,
        QUOTA_SET_LUA,
        keys.length,
        ...keys,
        now,
        lifecycleTtl,
        limitBytes,
        shouldReconcile ? QUOTA_RECONCILE_SWEEP_BATCH : QUOTA_EXPIRED_SWEEP_BATCH,
        shouldReconcile ? 1 : 0,
        size,
        serializedValue,
        resolvedTtlMs,
        registryKey ? manageMode : 0,
      );
      if (!registryKey) {
        if (!this.quotaMetaRegistered) {
          await this.runtimeNamespaceLifecycleService?.registerManagedKeys?.([
            this.lruKey(),
            this.sizesKey(),
            this.totalKey(),
          ]);
          this.quotaMetaRegistered = true;
        }
        if (usesLifecycleTtl) {
          await this.runtimeNamespaceLifecycleService?.registerManagedKey(
            decoratedKey,
          );
        } else {
          await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
            decoratedKey,
          );
        }
      }
      return;
    }

    if (registryKey && typeof this.redis.eval === 'function') {
      await evalRedisScript(
        this.redis,
        SYSTEM_SET_WITH_REGISTRY_LUA,
        2,
        decoratedKey,
        registryKey,
        serializedValue,
        resolvedTtlMs,
        manageMode,
        this.lifecycleTtlMs(),
      );
      return;
    }

    await this.redis.set(decoratedKey, serializedValue, 'PX', resolvedTtlMs);
    if (usesLifecycleTtl) {
      await this.runtimeNamespaceLifecycleService?.registerManagedKey(
        decoratedKey,
      );
    } else {
      await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
        decoratedKey,
      );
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

    const result = await evalRedisScript(
      this.redis,
      SET_MANY_IF_KEY_ABSENT_LUA,
      writes.length + 1,
      this.decorateKey(guardKey),
      ...writes.flatMap((write) => [write.decoratedKey]),
      ...writes.flatMap((write) => [write.serializedValue, write.ttlMs]),
    );
    if (result !== 1) return false;

    await this.unregisterManagedKeysBatch(
      writes.map((write) => write.decoratedKey),
    );
    if (this.policy.quota) {
      await this.trackAndEvict(
        writes.map((write) => ({
          key: write.decoratedKey,
          size: this.valueSize(write.serializedValue),
        })),
        Math.max(...writes.map((write) => write.ttlMs)),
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
    await evalRedisScript(
      this.redis,
      SET_MANY_AND_DELETE_LUA,
      writes.length + deletedKeys.length,
      ...writes.map((write) => write.decoratedKey),
      ...deletedKeys,
      writes.length,
      ...writes.flatMap((write) => [write.serializedValue, write.ttlMs]),
    );

    await this.unregisterManagedKeysBatch([
      ...writes.map((write) => write.decoratedKey),
      ...deletedKeys,
    ]);
    if (this.policy.quota) {
      if (deletedKeys.length > 0) await this.untrackMany(deletedKeys);
      if (writes.length > 0) {
        await this.trackAndEvict(
          writes.map((write) => ({
            key: write.decoratedKey,
            size: this.valueSize(write.serializedValue),
          })),
          Math.max(...writes.map((write) => write.ttlMs)),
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
    const result = await evalRedisScript(
      this.redis,
      COMPARE_AND_SET_LUA,
      1,
      decoratedKey,
      this.serialize(expectedValue),
      serializedValue,
      ttlMs > 0 ? ttlMs : this.lifecycleTtlMs(),
    );
    if (result === 1 && this.policy.quota) {
      await this.trackAndEvict(
        [{ key: decoratedKey, size }],
        ttlMs > 0 ? ttlMs : this.lifecycleTtlMs(),
      );
    }
    return result === 1;
  }

  async exists(key: string, value: unknown): Promise<boolean> {
    const decoratedKey = this.decorateKey(key);
    const current = this.policy.quota
      ? await this.quotaGetRaw(decoratedKey)
      : await this.redis.get(decoratedKey);
    const parsed = this.deserialize(current);
    const checkValue = this.deserialize(this.serialize(value));
    return JSON.stringify(parsed) === JSON.stringify(checkValue);
  }

  async deleteKey(key: string): Promise<void> {
    const decoratedKey = this.decorateKey(key);
    const registryKey = this.managedKeyRegistryKey();
    if (this.policy.quota) {
      const ttlMs = this.lifecycleTtlMs();
      const keys = registryKey
        ? [this.lruKey(), this.sizesKey(), this.totalKey(), decoratedKey, registryKey]
        : [this.lruKey(), this.sizesKey(), this.totalKey(), decoratedKey];
      await evalRedisScript(
        this.redis,
        QUOTA_DELETE_LUA,
        keys.length,
        ...keys,
        ttlMs,
        registryKey ? 1 : 0,
        0,
      );
      if (!registryKey) {
        await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
          decoratedKey,
        );
      }
      return;
    }

    if (registryKey && typeof this.redis.eval === 'function') {
      await evalRedisScript(
        this.redis,
        SYSTEM_DEL_WITH_REGISTRY_LUA,
        2,
        decoratedKey,
        registryKey,
      );
      return;
    }

    await this.redis.del(decoratedKey);
    await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
      decoratedKey,
    );
  }

  /**
   * `GETDEL` is one atomic server-side operation, so two concurrent callers can
   * never both receive the same value. A read-then-delete pair would let both
   * requests observe the value before either deletion landed.
   */
  getAndDelete<T = unknown>(key: string): Promise<T | null>;
  async getAndDelete(key: string): Promise<unknown> {
    const decoratedKey = this.decorateKey(key);
    const registryKey = this.managedKeyRegistryKey();
    if (this.policy.quota) {
      const ttlMs = this.lifecycleTtlMs();
      const keys = registryKey
        ? [this.lruKey(), this.sizesKey(), this.totalKey(), decoratedKey, registryKey]
        : [this.lruKey(), this.sizesKey(), this.totalKey(), decoratedKey];
      const current = (await evalRedisScript(
        this.redis,
        QUOTA_DELETE_LUA,
        keys.length,
        ...keys,
        ttlMs,
        registryKey ? 1 : 0,
        1,
      )) as string | null;
      if (!registryKey) {
        await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
          decoratedKey,
        );
      }
      return this.deserialize(current ?? null);
    }

    if (registryKey && typeof this.redis.eval === 'function') {
      const current = (await evalRedisScript(
        this.redis,
        SYSTEM_GETDEL_WITH_REGISTRY_LUA,
        2,
        decoratedKey,
        registryKey,
      )) as string | null;
      return this.deserialize(current ?? null);
    }

    const current = await this.redis.getdel(decoratedKey);
    await this.runtimeNamespaceLifecycleService?.unregisterManagedKey(
      decoratedKey,
    );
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
        if (keys.length > 0) {
          await this.redis.del(...keys);
          await this.unregisterManagedKeysBatch(keys);
        }
        cursor = nextCursor;
      } while (cursor !== '0');
      await this.redis.del(this.lruKey(), this.sizesKey(), this.totalKey());
      await this.unregisterManagedKeysBatch([
        this.lruKey(),
        this.sizesKey(),
        this.totalKey(),
      ]);
      this.quotaMetaRegistered = false;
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
        await this.unregisterManagedKeysBatch(deletableKeys);
      }
      cursor = nextCursor;
    } while (cursor !== '0');
  }

  private async quotaGetRaw(decoratedKey: string): Promise<string | null> {
    const now = Date.now();
    const ttlMs = this.lifecycleTtlMs();
    const touchMetaInterval = Math.min(30_000, Math.floor(ttlMs / 4));
    const shouldTouchMeta = now - this.lastMetaTouchAt >= touchMetaInterval;
    const current = (await evalRedisScript(
      this.redis,
      QUOTA_GET_LUA,
      4,
      this.lruKey(),
      this.sizesKey(),
      this.totalKey(),
      decoratedKey,
      now,
      ttlMs,
      shouldTouchMeta ? 1 : 0,
    )) as string | null | false;
    if (current === null || current === false) return null;
    if (shouldTouchMeta) {
      this.lastMetaTouchAt = now;
    }
    return current;
  }

  private managedKeyRegistryKey(): string | null {
    const fn = this.runtimeNamespaceLifecycleService?.getManagedKeyRegistryKey;
    return typeof fn === 'function'
      ? fn.call(this.runtimeNamespaceLifecycleService)
      : null;
  }

  private async unregisterManagedKeysBatch(keys: string[]): Promise<void> {
    if (keys.length === 0 || !this.runtimeNamespaceLifecycleService) return;
    if (
      typeof this.runtimeNamespaceLifecycleService.unregisterManagedKeys ===
      'function'
    ) {
      await this.runtimeNamespaceLifecycleService.unregisterManagedKeys(keys);
      return;
    }
    for (const key of keys) {
      await this.runtimeNamespaceLifecycleService.unregisterManagedKey(key);
    }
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
    const len = value.length;
    if (len === 0) return value;
    const first = value.charCodeAt(0);
    const last = value.charCodeAt(len - 1);
    if (
      first <= 32 ||
      last <= 32 ||
      first === 123 ||
      first === 91 ||
      first === 34
    ) {
      try {
        return JSON.parse(value);
      } catch {
        return value;
      }
    }
    if (first === 116) return value === 'true' ? true : value;
    if (first === 102) return value === 'false' ? false : value;
    if (first === 110) return value === 'null' ? null : value;
    if (first === 45 || (first >= 48 && first <= 57)) {
      return JSON_NUMBER_RE.test(value) ? Number(value) : value;
    }
    return value;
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

  private async trackAndEvict(
    entries: Array<{ key: string; size: number }>,
    maxEntryTtlMs?: number,
  ): Promise<void> {
    if (entries.length === 0) return;
    const limitBytes = this.policy.quota?.limitBytes ?? 0;
    const ttlMs = this.lifecycleTtlMs();
    const now = Date.now();
    this.lastMetaTouchAt = now;
    const shouldReconcile =
      now - this.lastQuotaReconcileAt >= QUOTA_RECONCILE_INTERVAL_MS;
    if (shouldReconcile) this.lastQuotaReconcileAt = now;
    const registryKey = this.managedKeyRegistryKey();
    const keys = registryKey
      ? [
          this.lruKey(),
          this.sizesKey(),
          this.totalKey(),
          registryKey,
          ...entries.map((entry) => entry.key),
        ]
      : [
          this.lruKey(),
          this.sizesKey(),
          this.totalKey(),
          ...entries.map((entry) => entry.key),
        ];
    await evalRedisScript(
      this.redis,
      QUOTA_TRACK_AND_EVICT_LUA,
      keys.length,
      ...keys,
      now,
      ttlMs,
      limitBytes,
      shouldReconcile ? QUOTA_RECONCILE_SWEEP_BATCH : QUOTA_EXPIRED_SWEEP_BATCH,
      shouldReconcile ? 1 : 0,
      registryKey ? 1 : 0,
      maxEntryTtlMs ?? ttlMs,
      ...entries.map((entry) => entry.size),
    );
    if (!registryKey && !this.quotaMetaRegistered) {
      await this.runtimeNamespaceLifecycleService?.registerManagedKeys?.([
        this.lruKey(),
        this.sizesKey(),
        this.totalKey(),
      ]);
      this.quotaMetaRegistered = true;
    }
  }

  private async untrackMany(keys: string[]): Promise<void> {
    if (keys.length === 0) return;
    const ttlMs = this.lifecycleTtlMs();
    await evalRedisScript(
      this.redis,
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
}
