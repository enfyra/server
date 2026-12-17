import { EventEmitter2 } from 'eventemitter2';
import { BaseCacheService } from '../../src/engines/cache';
import { CACHE_EVENTS, CACHE_IDENTIFIERS } from '../../src/shared/utils/cache-events.constants';

class TestCache extends BaseCacheService<Map<string, string>> {
  loadCalls = 0;
  partialCalls = 0;
  failPartial = false;
  lastPayload: { ids?: string[] } | null = null;

  constructor() {
    super({
      cacheIdentifier: CACHE_IDENTIFIERS.SETTING,
      colorCode: '',
      cacheName: 'TestCache',
    });
  }

  supportsPartialReload(): boolean {
    return true;
  }

  protected async loadFromDb(): Promise<any> {
    this.loadCalls++;
    return { k: 'v' };
  }

  protected transformData(raw: any): Map<string, string> {
    return new Map(Object.entries(raw));
  }

  protected async applyPartialUpdate(payload: {
    ids?: string[];
  }): Promise<void> {
    this.partialCalls++;
    this.lastPayload = payload;
    if (this.failPartial) {
      throw new Error('partial failed');
    }
  }
}

describe('BaseCacheService', () => {
  it('deduplicates concurrent reload() to one loadFromDb', async () => {
    const c = new TestCache();
    const a = c.reload(false);
    const b = c.reload(false);
    await Promise.all([a, b]);
    expect(c.loadCalls).toBe(1);
  });

  it('applies a partial invalidation after an already-running full load', async () => {
    const c = new TestCache();
    let release!: () => void;
    const blocked = new Promise<void>((resolve) => {
      release = resolve;
    });
    vi.spyOn(c as any, 'loadFromDb').mockImplementation(async () => {
      await blocked;
      return { k: 'v' };
    });
    const full = c.reload(false);
    const partial = c.partialReload({ ids: ['new'] }, false);
    release();
    await Promise.all([full, partial]);
    expect(c.partialCalls).toBe(1);
  });

  it('partialReload on failure falls back to full reload', async () => {
    const c = new TestCache();
    c.failPartial = true;
    await c.reload(false);
    expect(c.loadCalls).toBe(1);
    await c.partialReload({ ids: ['x'] }, false);
    expect(c.partialCalls).toBe(1);
    expect(c.loadCalls).toBe(2);
  });

  it('partialReload after successful reload does not trigger another full load', async () => {
    const c = new TestCache();
    await c.reload(false);
    expect(c.loadCalls).toBe(1);
    await c.partialReload({ ids: ['a', 'b'] }, false);
    expect(c.partialCalls).toBe(1);
    expect(c.loadCalls).toBe(1);
    expect(c.lastPayload).toEqual({ ids: ['a', 'b'] });
  });

  it('skips Redis snapshot reads in ensureLoaded() once cacheLoaded is true', async () => {
    const getSnapshot = vi.fn(async () => ({
      data: new Map([['k', 'v']]),
      version: 'v1',
    }));
    const store = {
      isEnabled: () => true,
      getSnapshot,
      runWithPublication: async (work: () => Promise<void>) => work(),
    };
    const cache = new (class extends TestCache {
      constructor() {
        super();
        (this as any).redisRuntimeCacheStore = store;
      }
      async checkLoaded(): Promise<void> {
        await this.ensureLoaded();
      }
    })();

    await cache.checkLoaded();
    await cache.checkLoaded();
    await cache.checkLoaded();

    expect(getSnapshot).toHaveBeenCalledTimes(1);
  });

  it('does not crash getCount or reload twice when shared-cache applyPartialUpdate calls reloadFromPartial', async () => {
    const emitter = new EventEmitter2();
    const loadedEvents: number[] = [];
    emitter.on(`${CACHE_IDENTIFIERS.SETTING}_LOADED`, () => {
      loadedEvents.push(1);
    });
    let currentSnapshot = { data: new Map([['k', 'v']]), version: 'v1' };
    const store = {
      isEnabled: () => true,
      getSnapshot: vi.fn(async () => currentSnapshot),
      setSnapshot: vi.fn(async (_id: string, data: Map<string, string>) => {
        currentSnapshot = { data, version: 'v2' };
      }),
      acquireRefreshLockWithWait: vi.fn(async () => 'lock-1'),
      releaseRefreshLock: vi.fn(async () => undefined),
      runWithPublication: async (work: () => Promise<void>) => work(),
    };
    const cache = new (class extends TestCache {
      constructor() {
        super();
        (this as any).eventEmitter = emitter;
        (this as any).redisRuntimeCacheStore = store;
        emitter.once(CACHE_EVENTS.SYSTEM_READY, () => {
          (this as any).sharedRuntimeCacheSystemReady = true;
          (this as any).releaseLocalCacheAfterSharedAccess();
        });
      }
      protected override getCount(): number {
        return this.cache.size;
      }
      protected override async applyPartialUpdate(): Promise<void> {
        await this.reloadFromPartial();
      }
    })();

    await cache.reload(false);
    emitter.emit(CACHE_EVENTS.SYSTEM_READY);
    expect((cache as any).cache).toBeUndefined();

    loadedEvents.length = 0;
    cache.loadCalls = 0;

    await cache.partialReload({ ids: ['1'] }, false);

    expect(cache.loadCalls).toBe(1);
    expect(loadedEvents).toHaveLength(1);
    expect(store.releaseRefreshLock).toHaveBeenCalled();
  });
});
