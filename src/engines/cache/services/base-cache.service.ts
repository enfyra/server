import { Logger } from '../../../shared/logger';
import { EventEmitter2 } from 'eventemitter2';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { logMemory } from '../../../shared/utils/memory-log.util';
import {
  CACHE_EVENTS,
  CACHE_IDENTIFIERS,
  TCacheInvalidationPayload,
} from '../../../shared/utils/cache-events.constants';
import { RedisRuntimeCacheStore } from './redis-runtime-cache-store.service';
import {
  runWithCacheVerboseTrace,
  summarizeCacheValue,
} from '../../../shared/cache-verbose-trace';

type CacheIdentifier =
  (typeof CACHE_IDENTIFIERS)[keyof typeof CACHE_IDENTIFIERS];

export interface CacheConfig {
  cacheIdentifier: CacheIdentifier;
  colorCode: string;
  cacheName: string;
}

export abstract class BaseCacheService<T> {
  protected readonly logger: Logger;
  protected cache!: T;
  protected cacheLoaded = false;
  protected isLoading = false;
  protected loadingPromise: Promise<void> | null = null;
  private sharedRefreshLockValue: string | null = null;
  private sharedRuntimeCacheSystemReady = false;
  private reloadedFromPartial = false;
  private partialReloadQueue: Promise<void> = Promise.resolve();

  constructor(
    protected readonly config: CacheConfig,
    protected readonly eventEmitter?: EventEmitter2,
    protected readonly redisRuntimeCacheStore?: RedisRuntimeCacheStore,
  ) {
    this.logger = new Logger(`${config.colorCode}${config.cacheName}\x1b[0m`);
    this.eventEmitter?.once(CACHE_EVENTS.SYSTEM_READY, () => {
      this.sharedRuntimeCacheSystemReady = true;
      this.releaseLocalCacheAfterSharedAccess();
    });
  }

  async reload(publish = true): Promise<void> {
    if (this.usesSharedRuntimeCache())
      return this.redisRuntimeCacheStore!.runWithPublication(() =>
        this.reloadLocal(publish),
      );
    return this.reloadLocal(publish);
  }

  private async reloadLocal(_publish: boolean): Promise<void> {
    if (this.isLoading && this.loadingPromise) {
      return this.loadingPromise;
    }

    this.isLoading = true;
    this.loadingPromise = (async () => {
      try {
        const start = Date.now();
        logMemory(this.logger, 'cache reload start', {
          cache: this.config.cacheName,
        });
        this.logger.verbose(
          `cache-reload phase=start type=full id=${this.config.cacheIdentifier} shared=${this.usesSharedRuntimeCache()}`,
        );
        const data = await runWithCacheVerboseTrace(
          {
            cacheName: this.config.cacheName,
            cacheIdentifier: this.config.cacheIdentifier,
            reloadType: 'full',
          },
          () => this.loadFreshCacheData(),
        );
        this.logger.verbose(
          `cache-reload phase=transformed type=full id=${this.config.cacheIdentifier} shape=${summarizeCacheValue(data)}`,
        );
        logMemory(this.logger, 'cache reload data loaded', {
          cache: this.config.cacheName,
        });
        await this.setLoadedCache(data, { persistShared: true });
        this.logger.verbose(
          `cache-reload phase=loaded type=full id=${this.config.cacheIdentifier} count=${this.getCount()} sharedPersisted=${this.usesSharedRuntimeCache()}`,
        );

        const elapsed = Date.now() - start;
        this.logger.log(`Loaded ${this.getLogCount()} in ${elapsed}ms`);
        logMemory(this.logger, 'cache reload done', {
          cache: this.config.cacheName,
          durationMs: elapsed,
          count: this.getLogCount(),
        });

        this.emitLoadedEvent();
      } catch (error) {
        await this.releaseActiveSharedLock();
        this.logger.error('Failed to reload cache:', error);
        throw error;
      } finally {
        this.releaseLocalCacheAfterSharedAccess();
        this.isLoading = false;
        this.loadingPromise = null;
      }
    })();

    return this.loadingPromise;
  }

  async partialReload(
    payload: TCacheInvalidationPayload,
    publish = true,
  ): Promise<void> {
    const run = async (): Promise<void> => {
      if (this.usesSharedRuntimeCache())
        return this.redisRuntimeCacheStore!.runWithPublication(() =>
          this.partialReloadLocal(payload, publish),
        );
      return this.partialReloadLocal(payload, publish);
    };
    const next = this.partialReloadQueue.catch(() => undefined).then(run);
    this.partialReloadQueue = next;
    return next;
  }

  private async partialReloadLocal(
    payload: TCacheInvalidationPayload,
    _publish: boolean,
  ): Promise<void> {
    if (this.isLoading && this.loadingPromise) {
      await this.loadingPromise;
    }
    try {
      const start = Date.now();
      logMemory(this.logger, 'cache partial reload start', {
        cache: this.config.cacheName,
        table: payload.table,
        scope: payload.scope,
        ids: payload.ids?.length ?? 0,
      });
      this.logger.verbose(
        `cache-reload phase=start type=partial id=${this.config.cacheIdentifier} table=${payload.table} scope=${payload.scope ?? 'unknown'} ids=${payload.ids?.length ?? 0} shared=${this.usesSharedRuntimeCache()}`,
      );
      if (this.usesSharedRuntimeCache()) {
        if (!this.redisRuntimeCacheStore!.hasActivePublication?.()) {
          const lockValue =
            await this.redisRuntimeCacheStore!.acquireRefreshLockWithWait(
              this.config.cacheIdentifier,
            );
          if (!lockValue) {
            throw new Error(
              `${this.config.cacheName} shared cache refresh lock timed out`,
            );
          }
          this.sharedRefreshLockValue = lockValue;
        }
        const snapshot = await this.redisRuntimeCacheStore!.getSnapshot<T>(
          this.config.cacheIdentifier,
        );
        if (!snapshot) {
          await this.releaseActiveSharedLock();
          await this.reload(_publish);
          return;
        }
        this.cache = snapshot.data;
      }
      this.reloadedFromPartial = false;
      const changed = await runWithCacheVerboseTrace(
        {
          cacheName: this.config.cacheName,
          cacheIdentifier: this.config.cacheIdentifier,
          reloadType: 'partial',
        },
        () => this.applyPartialUpdate(payload),
      );
      if (this.reloadedFromPartial) {
        this.reloadedFromPartial = false;
        return;
      }
      if (changed === false) return;
      this.logger.verbose(
        `cache-reload phase=transformed type=partial id=${this.config.cacheIdentifier} shape=${summarizeCacheValue(this.cache)}`,
      );
      if (this.usesSharedRuntimeCache()) {
        if (this.cache === undefined) {
          const snapshot = await this.redisRuntimeCacheStore!.getSnapshot<T>(
            this.config.cacheIdentifier,
          );
          if (!snapshot) {
            throw new Error(
              `${this.config.cacheName} shared cache is unavailable after reload`,
            );
          }
          this.cacheLoaded = true;
        } else {
          await this.persistSharedCache(this.cache);
        }
      }
      const elapsed = Date.now() - start;
      this.logger.verbose(
        `cache-reload phase=loaded type=partial id=${this.config.cacheIdentifier} count=${this.getCount()} sharedPersisted=${this.usesSharedRuntimeCache()}`,
      );
      this.logger.log(
        `Partial reload (${payload.ids?.length ?? 0} ids) in ${elapsed}ms`,
      );
      logMemory(this.logger, 'cache partial reload done', {
        cache: this.config.cacheName,
        table: payload.table,
        scope: payload.scope,
        ids: payload.ids?.length ?? 0,
        durationMs: elapsed,
      });

      this.emitLoadedEvent();
    } catch (error) {
      const fellBackToFull = this.reloadedFromPartial;
      this.reloadedFromPartial = false;
      await this.releaseActiveSharedLock();
      if (fellBackToFull) {
        throw error;
      }
      this.logger.warn(
        `Partial reload failed, falling back to full reload: ${getErrorMessage(error)}`,
      );
      await this.reload(_publish);
    } finally {
      this.reloadedFromPartial = false;
      await this.releaseActiveSharedLock();
      this.releaseLocalCacheAfterSharedAccess();
    }
  }

  protected async reloadFromPartial(): Promise<void> {
    await this.releaseActiveSharedLock();
    this.reloadedFromPartial = true;
    await this.reload();
  }

  supportsPartialReload(): boolean {
    return false;
  }

  protected async applyPartialUpdate(
    _payload: TCacheInvalidationPayload,
  ): Promise<void | false> {
    throw new Error('applyPartialUpdate not implemented');
  }

  protected abstract loadFromDb(): Promise<any>;

  protected abstract transformData(rawData: any): T;

  protected async beforeLoad(): Promise<void> {}

  protected async afterTransform(_data: T): Promise<void> {}

  protected async afterSharedCachePersist(_data: T): Promise<void> {}

  protected async afterSharedCacheHydrate(_data: T): Promise<void> {}

  protected emitLoadedEvent(): void {
    if (this.eventEmitter) {
      this.eventEmitter.emit(`${this.config.cacheIdentifier}_LOADED`);
    }
  }

  protected getLogCount(): string {
    return `${this.getCount()} items`;
  }

  protected getCount(): number {
    if (this.cache instanceof Map) {
      return this.cache.size;
    }
    if (Array.isArray(this.cache)) {
      return this.cache.length;
    }
    return 1;
  }

  isLoaded(): boolean {
    return this.cacheLoaded;
  }

  protected async ensureLoaded(): Promise<void> {
    if (this.isLoading && this.loadingPromise) {
      await this.loadingPromise;
    }
    if (this.cacheLoaded) {
      return;
    }
    if (this.usesSharedRuntimeCache()) {
      const snapshot = await this.redisRuntimeCacheStore!.getSnapshot<T>(
        this.config.cacheIdentifier,
      );
      if (snapshot) {
        this.cacheLoaded = true;
        return;
      }
    }
    await this.reload();
    if (this.isLoading && this.loadingPromise) {
      await this.loadingPromise;
    }
  }

  getRawCache(): T {
    if (this.usesSharedRuntimeCache()) {
      throw new Error(
        `${this.config.cacheName} is Redis-backed; use getCacheAsync()`,
      );
    }
    if (this.isLoading && this.loadingPromise) {
      this.logger.warn(
        'Cache reload in progress, returning stale data. Consider using await ensureLoaded() before access.',
      );
    }
    return this.cache;
  }

  async getCacheReadOnlyAsync(): Promise<T> {
    if (
      this.usesSharedRuntimeCache() &&
      this.redisRuntimeCacheStore!.hasActivePublication?.()
    ) {
      const snapshot =
        await this.redisRuntimeCacheStore!.getSnapshotReadOnly<T>(
          this.config.cacheIdentifier,
        );
      if (snapshot) {
        this.cacheLoaded = true;
        return snapshot.data;
      }
    }
    return this.getCacheAsync();
  }

  async getCacheAsync(): Promise<T> {
    if (this.usesSharedRuntimeCache()) {
      const snapshot = await this.redisRuntimeCacheStore!.getSnapshot<T>(
        this.config.cacheIdentifier,
      );
      if (snapshot) {
        this.cacheLoaded = true;
        return snapshot.data;
      }
      await this.reload();
      const refreshed = await this.redisRuntimeCacheStore!.getSnapshot<T>(
        this.config.cacheIdentifier,
      );
      if (!refreshed) {
        throw new Error(`${this.config.cacheName} shared cache is unavailable`);
      }
      return refreshed.data;
    }
    await this.ensureLoaded();
    return this.cache;
  }

  get cacheIdentifier(): CacheIdentifier {
    return this.config.cacheIdentifier;
  }

  usesSharedRuntimeCache(): boolean {
    return this.redisRuntimeCacheStore?.isEnabled() === true;
  }

  async syncFromSharedCache(timeoutMs = 10000): Promise<void> {
    if (!this.usesSharedRuntimeCache()) {
      await this.reload(false);
      return;
    }
    const snapshot = await this.redisRuntimeCacheStore!.waitForSnapshot<T>(
      this.config.cacheIdentifier,
      timeoutMs,
    );
    if (!snapshot) {
      throw new Error(`${this.config.cacheName} shared cache is unavailable`);
    }
    await this.afterSharedCacheHydrate(snapshot.data);
    this.logger.verbose(
      `cache-reload phase=shared-hydrated id=${this.config.cacheIdentifier} shape=${summarizeCacheValue(snapshot.data)}`,
    );
    this.cacheLoaded = true;
    this.emitLoadedEvent();
  }

  private async loadFreshCacheData(): Promise<T> {
    if (
      !this.usesSharedRuntimeCache() ||
      this.redisRuntimeCacheStore!.hasActivePublication?.()
    ) {
      await this.beforeLoad();
      const rawData = await this.loadFromDb();
      return this.transformData(rawData);
    }

    const lockValue =
      await this.redisRuntimeCacheStore!.acquireRefreshLockWithWait(
        this.config.cacheIdentifier,
      );
    if (!lockValue)
      throw new Error(
        `${this.config.cacheName} shared cache refresh lock timed out`,
      );

    try {
      await this.beforeLoad();
      const rawData = await this.loadFromDb();
      return this.transformData(rawData);
    } finally {
      this.sharedRefreshLockValue = lockValue;
    }
  }

  private async setLoadedCache(
    data: T,
    options: { persistShared: boolean },
  ): Promise<void> {
    this.cache = data;
    await this.afterTransform(data);
    if (this.usesSharedRuntimeCache() && options.persistShared) {
      await this.persistSharedCache(data);
    }
    this.cacheLoaded = true;
    await this.releaseActiveSharedLock();
  }

  private async persistSharedCache(data: T): Promise<void> {
    const startedAt = Date.now();
    await this.redisRuntimeCacheStore!.setSnapshot(
      this.config.cacheIdentifier,
      data,
    );
    await this.afterSharedCachePersist(data);
    this.logger.verbose(
      `cache-reload phase=shared-persisted id=${this.config.cacheIdentifier} shape=${summarizeCacheValue(data)} durationMs=${Date.now() - startedAt}`,
    );
  }

  private releaseLocalCacheAfterSharedAccess(): void {
    if (!this.usesSharedRuntimeCache()) return;
    if (!this.sharedRuntimeCacheSystemReady) return;
    this.cache = undefined as T;
  }

  private async releaseActiveSharedLock(): Promise<void> {
    if (!this.usesSharedRuntimeCache() || !this.sharedRefreshLockValue) return;
    const lockValue = this.sharedRefreshLockValue;
    this.sharedRefreshLockValue = null;
    await this.redisRuntimeCacheStore!.releaseRefreshLock(
      this.config.cacheIdentifier,
      lockValue,
    );
  }
}
