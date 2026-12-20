import type { Redis } from 'ioredis';
import { EnvService, InstanceService } from '../../../shared/services';
import { Logger } from '../../../shared/logger';
import { evalRedisScript } from '../utils/redis-eval-script.util';
type Timer = ReturnType<typeof setInterval>;

const DEFAULT_KEY_TTL_MS = 30 * 60 * 1000;
const DEFAULT_LEASE_TTL_MS = 60 * 1000;
const DEFAULT_RENEW_INTERVAL_MS = 20 * 1000;
const MIN_KEY_TTL_MS = 5 * 60 * 1000;
const SCAN_COUNT = 250;

const RENEW_MANAGED_KEYS_SCRIPT = `
local registry = KEYS[1]
local ttl = tonumber(ARGV[1])
if #KEYS <= 1 then return 0 end
local renewed = 0
for i = 2, #KEYS do
  local key = KEYS[i]
  local pttl = redis.call('PTTL', key)
  if pttl > 0 then
    if pttl < ttl then
      redis.call('PEXPIRE', key, ttl)
      renewed = renewed + 1
    end
  else
    redis.call('HDEL', registry, key)
  end
end
redis.call('PEXPIRE', registry, ttl)
return renewed
`;

const RELEASE_RENEW_LOCK_SCRIPT = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;

export class RuntimeNamespaceLifecycleService {
  private readonly logger = new Logger(RuntimeNamespaceLifecycleService.name);
  private readonly redis: Redis;
  private readonly envService: EnvService;
  private readonly instanceService: InstanceService;
  private readonly nodeName: string;
  private readonly instanceId: string;
  private readonly keyTtlMs: number;
  private readonly leaseTtlMs: number;
  private readonly renewIntervalMs: number;
  private readonly managedKeyRenewIntervalMs: number;
  private renewTimer: Timer | undefined;
  private managedKeyRenewTimer: Timer | undefined;
  private initPromise: Promise<void> | undefined;
  private lastRenewAt = 0;
  private dirtySinceLastRenew = false;
  private heartbeatPromise: Promise<void> | undefined;
  private renewPromise: Promise<void> | undefined;
  private running = false;
  private destroyed = false;
  private heartbeating = false;
  private renewing = false;

  constructor(deps: {
    redis: Redis;
    envService: EnvService;
    instanceService: InstanceService;
  }) {
    this.redis = deps.redis;
    this.envService = deps.envService;
    this.instanceService = deps.instanceService;
    this.nodeName = deps.envService.get('NODE_NAME') || 'enfyra';
    this.instanceId = deps.instanceService.getInstanceId();
    this.keyTtlMs = this.readPositiveNumber(
      'REDIS_NAMESPACE_KEY_TTL_MS',
      DEFAULT_KEY_TTL_MS,
      MIN_KEY_TTL_MS,
    );
    this.leaseTtlMs = this.readPositiveNumber(
      'REDIS_NAMESPACE_LEASE_TTL_MS',
      DEFAULT_LEASE_TTL_MS,
    );
    this.renewIntervalMs = Math.min(
      this.readPositiveNumber(
        'REDIS_NAMESPACE_RENEW_INTERVAL_MS',
        Math.min(
          DEFAULT_RENEW_INTERVAL_MS,
          Math.max(1000, this.leaseTtlMs / 3),
        ),
      ),
      Math.max(1000, Math.floor(this.keyTtlMs / 3)),
    );
    this.managedKeyRenewIntervalMs = Math.max(
      this.renewIntervalMs,
      Math.floor(this.keyTtlMs / 3),
    );
  }

  init(): Promise<void> {
    if (this.running) return this.initPromise ?? Promise.resolve();
    this.destroyed = false;
    this.running = true;
    this.initPromise = (async () => {
      try {
        await this.trackHeartbeat();
        if (this.destroyed || !this.running) return;
        await this.runScheduledManagedKeyRenew();
        if (this.destroyed || !this.running) return;
        this.renewTimer = setInterval(() => {
          void this.runHeartbeat();
        }, this.renewIntervalMs);
        this.renewTimer.unref?.();
        this.managedKeyRenewTimer = setInterval(() => {
          void this.runScheduledManagedKeyRenew();
        }, this.managedKeyRenewIntervalMs);
        this.managedKeyRenewTimer.unref?.();
      } catch (error) {
        this.running = false;
        throw error;
      }
    })().finally(() => {
      this.initPromise = undefined;
    });
    return this.initPromise;
  }

  async onDestroy(): Promise<void> {
    this.destroyed = true;
    this.running = false;
    if (this.renewTimer) clearInterval(this.renewTimer);
    if (this.managedKeyRenewTimer) clearInterval(this.managedKeyRenewTimer);
    this.renewTimer = undefined;
    this.managedKeyRenewTimer = undefined;
    const pending = [
      this.initPromise,
      this.heartbeatPromise,
      this.renewPromise,
    ].filter((p): p is Promise<void> => Boolean(p));
    if (pending.length > 0) {
      await Promise.allSettled(pending);
    }
    await this.redis.del(this.currentLeaseKey());
  }

  getKeyTtlMs(): number {
    return this.keyTtlMs;
  }

  getManagedKeyRegistryKey(): string {
    return this.managedKeyRegistry();
  }

  async touchKey(key: string, ttlMs = this.keyTtlMs): Promise<void> {
    if (ttlMs <= 0) return;
    await this.redis.pexpire(key, ttlMs);
  }

  async registerManagedKey(key: string): Promise<void> {
    if (!key) return;
    this.dirtySinceLastRenew = true;
    await this.redis
      .multi()
      .hset(this.managedKeyRegistry(), key, '1')
      .pexpire(this.managedKeyRegistry(), this.keyTtlMs)
      .exec();
  }

  async registerManagedKeys(keys: string[]): Promise<void> {
    if (!keys.length) return;
    this.dirtySinceLastRenew = true;
    const transaction = this.redis.multi();
    for (const key of keys)
      transaction.hset(this.managedKeyRegistry(), key, '1');
    await transaction.pexpire(this.managedKeyRegistry(), this.keyTtlMs).exec();
  }

  async unregisterManagedKeys(keys: string[]): Promise<void> {
    if (keys.length) await this.redis.hdel(this.managedKeyRegistry(), ...keys);
  }

  async unregisterManagedKey(key: string): Promise<void> {
    if (!key) return;
    await this.redis.hdel(this.managedKeyRegistry(), key);
  }

  async renewCurrentNamespaceKeys(): Promise<void> {
    if (this.renewing || this.destroyed) return;
    this.renewing = true;
    const task = (async () => {
      try {
        await this.trackHeartbeat();
        if (this.destroyed) return;
        const skipWindowMs = Math.floor(this.managedKeyRenewIntervalMs / 2);
        if (
          this.lastRenewAt > 0 &&
          !this.dirtySinceLastRenew &&
          Date.now() - this.lastRenewAt < skipWindowMs
        ) {
          return;
        }
        await this.renewManagedKeys({ requireLock: false });
      } catch (error) {
        this.logger.warn(
          `Runtime namespace renew failed: ${(error as Error).message}`,
        );
      } finally {
        this.renewing = false;
        this.renewPromise = undefined;
      }
    })();
    this.renewPromise = task;
    await task;
  }

  private async trackHeartbeat(): Promise<void> {
    if (this.destroyed) return;
    const task = this.heartbeat().finally(() => {
      this.heartbeatPromise = undefined;
    });
    this.heartbeatPromise = task;
    await task;
  }

  private async runHeartbeat(): Promise<void> {
    if (this.heartbeating || !this.running || this.destroyed) return;
    this.heartbeating = true;
    try {
      await this.trackHeartbeat();
    } catch (error) {
      this.logger.warn(
        `Runtime namespace heartbeat failed: ${(error as Error).message}`,
      );
    } finally {
      this.heartbeating = false;
    }
  }

  private async runScheduledManagedKeyRenew(): Promise<void> {
    if (this.renewing || !this.running || this.destroyed) return;
    this.renewing = true;
    const task = (async () => {
      try {
        await this.renewManagedKeys({ requireLock: true });
      } catch (error) {
        this.logger.warn(
          `Runtime namespace managed key renew failed: ${(error as Error).message}`,
        );
      } finally {
        this.renewing = false;
        this.renewPromise = undefined;
      }
    })();
    this.renewPromise = task;
    await task;
  }

  private async heartbeat(): Promise<void> {
    if (this.destroyed) return;
    const now = Date.now();
    const payload = JSON.stringify({
      namespace: this.nodeName,
      instanceId: this.instanceId,
      updatedAt: new Date(now).toISOString(),
    });
    await this.redis
      .pipeline()
      .set(this.currentLeaseKey(), payload, 'PX', this.leaseTtlMs)
      .exec();
  }

  private async renewManagedKeys({
    requireLock,
  }: {
    requireLock: boolean;
  }): Promise<void> {
    const registryKey = this.managedKeyRegistry();
    const lockKey = this.renewLockKey();
    if (requireLock) {
      const lockTtlMs = Math.max(
        10,
        Math.floor(this.managedKeyRenewIntervalMs / 2),
      );
      const acquired = await this.redis.set(
        lockKey,
        this.instanceId,
        'PX',
        lockTtlMs,
        'NX',
      );
      if (acquired !== 'OK') return;
    }
    try {
      let cursor = '0';
      do {
        if (this.destroyed) break;
        const [nextCursor, fields] = await this.redis.hscan(
          registryKey,
          cursor,
          'COUNT',
          SCAN_COUNT,
        );
        const keys = fields.filter((_, index) => index % 2 === 0);
        for (let i = 0; i < keys.length; i += SCAN_COUNT) {
          if (this.destroyed) break;
          const chunk = keys.slice(i, i + SCAN_COUNT);
          if (chunk.length === 0) continue;
          await evalRedisScript(
            this.redis,
            RENEW_MANAGED_KEYS_SCRIPT,
            chunk.length + 1,
            registryKey,
            ...chunk,
            this.keyTtlMs,
          );
        }
        cursor = nextCursor;
      } while (!this.destroyed && cursor !== '0');
      this.lastRenewAt = Date.now();
      this.dirtySinceLastRenew = false;
    } catch (error) {
      if (requireLock) {
        await evalRedisScript(
          this.redis,
          RELEASE_RENEW_LOCK_SCRIPT,
          1,
          lockKey,
          this.instanceId,
        ).catch(() => {});
      }
      throw error;
    }
  }

  private managedKeyRegistry(): string {
    return `${this.nodeName}:runtime_lifecycle:managed_cache_keys`;
  }

  private renewLockKey(): string {
    return `${this.nodeName}:runtime_lifecycle:renew_lock`;
  }

  private currentLeaseKey(): string {
    return `${this.nodeName}:runtime_lifecycle:lease:${this.instanceId}`;
  }

  private readPositiveNumber(
    key: Parameters<EnvService['get']>[0],
    fallback: number,
    minValue = 1,
  ): number {
    const value = Number(this.envService.get(key));
    if (!Number.isFinite(value) || value <= 0) return fallback;
    if (this.envService.get('NODE_ENV') === 'test') return value;
    return Math.max(value, minValue);
  }
}
