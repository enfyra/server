import { EventEmitter2 } from 'eventemitter2';
import { QueryBuilderService } from '@enfyra/kernel';
import { Logger } from '../../../shared/logger';
import { ENFYRA_ADMIN_WEBSOCKET_NAMESPACE } from '../../../shared/utils/constant';
import { getErrorMessage } from '../../../shared/utils/error.util';
import {
  CACHE_EVENTS,
  CACHE_IDENTIFIERS,
} from '../../../shared/utils/cache-events.constants';
import type { Cradle } from '../../../container';
import type { PackageRuntimeStatus } from '../../../shared/types/package-runtime.types';
import {
  PackageCdnLoaderService,
  extractErrorMessage,
} from './package-cdn-loader.service';

export type { PackageRuntimeStatus } from '../../../shared/types/package-runtime.types';

const SYSTEM_EVENT_PREFIX = '$system:package';
const RECOVERY_PACKAGE_STATUSES = ['failed', 'installing', 'updating'];
const PRELOAD_PACKAGE_STATUSES = ['installed', ...RECOVERY_PACKAGE_STATUSES];

export class PackageRuntimeService {
  private readonly logger = new Logger(PackageRuntimeService.name);
  private readonly queryBuilderService: QueryBuilderService;
  private readonly packageCdnLoaderService: PackageCdnLoaderService;
  private readonly eventEmitter: EventEmitter2;
  private readonly lazyRef: Cradle;
  private initialized = false;
  private systemReady = false;
  private preloadScheduled = false;
  private preloadRunning = false;
  private preloadRequested = false;
  private lastPreload: PackageRuntimeStatus['lastPreload'];
  private lastSyncCompletedAt = 0;
  private lastSyncHadWork = false;
  private lastSawRecoveryStatus = false;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    eventEmitter: EventEmitter2;
    packageCdnLoaderService: PackageCdnLoaderService;
    lazyRef: Cradle;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.eventEmitter = deps.eventEmitter;
    this.packageCdnLoaderService = deps.packageCdnLoaderService;
    this.lazyRef = deps.lazyRef;
  }

  init(): void {
    if (this.initialized) return;
    this.initialized = true;
    this.eventEmitter.on(
      CACHE_EVENTS.RUNTIME_CACHE_ACTIVATED,
      (event: { identifier?: string }) => {
        if (event?.identifier === CACHE_IDENTIFIERS.PACKAGE) {
          this.schedulePackagePreload();
        }
      },
    );
    this.eventEmitter.once(CACHE_EVENTS.SYSTEM_READY, () => {
      this.systemReady = true;
      if (
        this.lastSyncCompletedAt > 0 &&
        !this.lastSyncHadWork &&
        !this.lastSawRecoveryStatus &&
        !this.preloadRunning &&
        !this.preloadScheduled
      ) {
        return;
      }
      this.schedulePackagePreload();
    });
    this.startPackagePreload();
  }

  schedulePackagePreload(): void {
    this.preloadRequested = true;
    if (this.preloadScheduled || this.preloadRunning) return;

    this.preloadScheduled = true;
    setImmediate(() => {
      this.preloadScheduled = false;
      this.startPackagePreload();
    });
  }

  private startPackagePreload(): void {
    this.preloadRunning = true;
    this.preloadRequested = false;
    this.preloadPackagesFromCdn()
      .catch((error) => {
        const message = getErrorMessage(error);
        this.lastPreload = {
          status: 'degraded',
          startedAt: this.lastPreload?.startedAt ?? new Date().toISOString(),
          completedAt: new Date().toISOString(),
          error: message,
        };
        this.logger.error(`CDN preload failed (non-blocking): ${message}`);
      })
      .finally(() => {
        this.preloadRunning = false;
        if (this.preloadRequested) this.schedulePackagePreload();
      });
  }

  getStatus(): PackageRuntimeStatus {
    return {
      initialized: this.initialized,
      systemReady: this.systemReady,
      preloadRunning: this.preloadRunning,
      preloadRequested: this.preloadRequested,
      ...(this.lastPreload ? { lastPreload: { ...this.lastPreload } } : {}),
    };
  }

  private emitEvent(event: string, data: any) {
    try {
      const gateway = this.lazyRef.dynamicWebSocketGateway;
      if (!gateway?.server) return;
      gateway.emitToNamespace(
        ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
        `${SYSTEM_EVENT_PREFIX}:${event}`,
        data,
      );
    } catch (error) {
      this.logger.warn(
        `Failed to emit WS event ${event}: ${getErrorMessage(error)}`,
      );
    }
  }

  private emitPackageCacheInvalidation() {
    this.eventEmitter.emit(CACHE_EVENTS.INVALIDATE, {
      table: 'enfyra_package',
      action: 'reload',
      scope: 'full',
      timestamp: Date.now(),
    });
  }

  private async updatePackageStatus(
    id: string | number,
    status: string,
    extra?: Record<string, any>,
  ) {
    try {
      await this.queryBuilderService.update('enfyra_package', id, {
        status,
        ...extra,
      });
    } catch (error) {
      this.logger.error(
        `Failed to update status to ${status} for package ${id}: ${getErrorMessage(error)}`,
      );
    }
  }

  private async preloadPackagesFromCdn(): Promise<void> {
    const startedAt = new Date().toISOString();
    this.lastPreload = { status: 'running', startedAt };

    const packagesWithMeta = await this.loadPackagesForSync();
    this.lastSawRecoveryStatus = packagesWithMeta.some((pkg) =>
      RECOVERY_PACKAGE_STATUSES.includes(pkg.status),
    );
    const allowedStatuses = this.systemReady ? PRELOAD_PACKAGE_STATUSES : ['installed'];
    const toPreload = packagesWithMeta.filter(
      (pkg) =>
        allowedStatuses.includes(pkg.status) &&
        (RECOVERY_PACKAGE_STATUSES.includes(pkg.status) ||
          !this.packageCdnLoaderService.isLoaded(pkg.name, pkg.version)),
    );

    if (toPreload.length === 0) {
      this.lastSyncCompletedAt = Date.now();
      this.lastSyncHadWork = false;
      this.lastPreload = {
        status: 'ok',
        startedAt,
        completedAt: new Date().toISOString(),
        loaded: 0,
        failed: 0,
      };
      return;
    }
    this.lastSyncHadWork = true;

    const retryCount = toPreload.filter((p) =>
      RECOVERY_PACKAGE_STATUSES.includes(p.status),
    ).length;
    this.logger.log(
      `Preloading ${toPreload.length} packages from CDN${retryCount ? ` (${retryCount} retrying)` : ''}...`,
    );

    this.emitEvent('installing', {
      packages: toPreload.map((p) => ({
        id: p.id,
        name: p.name,
        version: p.version,
      })),
    });

    let loaded = 0;
    let failed = 0;
    let membershipChanged = false;

    let nextPackage = 0;
    const prepare = async () => {
      while (nextPackage < toPreload.length) {
        const pkg = toPreload[nextPackage++]!;
        try {
          if (!this.packageCdnLoaderService.isLoaded(pkg.name, pkg.version)) {
            await this.packageCdnLoaderService.loadPackage(pkg.name, pkg.version);
          }
          if (RECOVERY_PACKAGE_STATUSES.includes(pkg.status)) {
            this.packageCdnLoaderService.clearDirectoryCache?.();
            this.lazyRef.runtimeRegistryService?.upsertInstalledPackage?.(pkg.name);
            await this.updatePackageStatus(pkg.id, 'installed', {
              lastError: null,
            });
          }
          membershipChanged ||= RECOVERY_PACKAGE_STATUSES.includes(pkg.status);
          this.emitEvent('installed', {
            id: pkg.id,
            name: pkg.name,
            version: pkg.version,
          });
          loaded++;
        } catch (error) {
          const errorDetail = extractErrorMessage(error);
          this.logger.error(`CDN preload failed for ${pkg.name}: ${errorDetail}`);
          await this.updatePackageStatus(pkg.id, 'failed', {
            lastError: errorDetail,
          });
          membershipChanged ||= pkg.status === 'installed';
          this.emitEvent('failed', {
            id: pkg.id,
            name: pkg.name,
            version: pkg.version,
            error: errorDetail,
            operation: 'preload',
          });
          failed++;
        }
      }
    };
    const outcomes = await Promise.allSettled(
      Array.from({ length: Math.min(3, toPreload.length) }, prepare),
    );
    const failure = outcomes.find((outcome) => outcome.status === 'rejected');
    if (failure?.status === 'rejected') throw failure.reason;

    if (membershipChanged) {
      this.emitPackageCacheInvalidation();
    }

    this.lastPreload = {
      status: failed > 0 ? 'degraded' : 'ok',
      startedAt,
      completedAt: new Date().toISOString(),
      loaded,
      failed,
    };
    this.logger.log(
      `CDN preload done: ${loaded} loaded${failed ? `, ${failed} failed` : ''}`,
    );
  }

  private async loadPackagesForSync(): Promise<
    Array<{
      id: string | number;
      name: string;
      version: string;
      status: string;
    }>
  > {
    const result = await this.queryBuilderService.find({
      table: 'enfyra_package',
      fields: ['id', 'name', 'version', 'status'],
      filter: {
        isEnabled: true,
        type: 'Server',
      },
      limit: -1,
    });

    return result.data.map((p: any) => ({
      id: p.id || p._id,
      name: p.name,
      version: p.version || 'latest',
      status: p.status || 'installed',
    }));
  }
}
