import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { env } from '../../src/env';
import { FlowExecutionQueueService } from '../../src/modules/flow/queues/flow-execution-queue.service';
import {
  phaseDeferredParallel,
  phasePublishActivatedSnapshots,
  phaseReloadRepair,
} from '../../src/wiring/init/phases';

describe('Wave 5 preflight, shutdown, and flow queue close regressions', () => {
  it('parses ENFYRA_PREFLIGHT safely across omitted, empty, 0, and 1', async () => {
    const prev = process.env.ENFYRA_PREFLIGHT;
    try {
      delete process.env.ENFYRA_PREFLIGHT;
      vi.resetModules();
      expect((await import('../../src/env')).env.ENFYRA_PREFLIGHT).toBe(false);

      process.env.ENFYRA_PREFLIGHT = '';
      vi.resetModules();
      expect((await import('../../src/env')).env.ENFYRA_PREFLIGHT).toBe(false);

      process.env.ENFYRA_PREFLIGHT = '0';
      vi.resetModules();
      expect((await import('../../src/env')).env.ENFYRA_PREFLIGHT).toBe(false);

      process.env.ENFYRA_PREFLIGHT = '1';
      vi.resetModules();
      expect((await import('../../src/env')).env.ENFYRA_PREFLIGHT).toBe(true);
    } finally {
      if (prev === undefined) delete process.env.ENFYRA_PREFLIGHT;
      else process.env.ENFYRA_PREFLIGHT = prev;
      vi.resetModules();
    }
  });

  it('skips reload repair, shared snapshot commit, and cleanup workers when ENFYRA_PREFLIGHT is true', async () => {
    const prev = env.ENFYRA_PREFLIGHT;
    const markInterruptedReloadsFailed = vi.fn(async () => undefined);
    const commitPublication = vi.fn(async () => undefined);
    const stageSnapshotFromCache = vi.fn(async (id: string) => ({ id }));
    const activateSnapshots = vi.fn();
    const fileCleanupInit = vi.fn(async () => undefined);
    const sessionCleanupInit = vi.fn(async () => undefined);
    const userRevocationInit = vi.fn(async () => undefined);
    const patVerifierInit = vi.fn(async () => undefined);
    const oauthExchangeInit = vi.fn(async () => undefined);
    const mongoMigrationInit = vi.fn(async () => undefined);

    const noopService = {} as any;
    const publishCradle = {
      runtimeRegistryService: { stageSnapshotFromCache, activateSnapshots },
      redisRuntimeCacheStore: { commitPublication },
      metadataCacheService: noopService,
      routeCacheService: noopService,
      fieldPermissionCacheBuilder: noopService,
      columnRuleCacheBuilder: noopService,
      settingCacheService: noopService,
      storageConfigCacheBuilder: noopService,
      oauthConfigCacheBuilder: noopService,
      corsOriginCacheBuilder: noopService,
      websocketCacheBuilder: noopService,
      flowCacheBuilder: noopService,
      packageCacheService: noopService,
      sharedHelperCacheService: noopService,
      folderTreeCacheService: noopService,
      guardCacheBuilder: noopService,
      gqlDefinitionCacheService: noopService,
    } as any;

    const deferredCradle = {
      fileCleanupService: { init: fileCleanupInit },
      sessionCleanupService: { init: sessionCleanupInit },
      userRevocationService: { init: userRevocationInit },
      patVerifierService: { init: patVerifierInit },
      oauthExchangeCodeService: { init: oauthExchangeInit },
      mongoPhysicalMigrationService: { init: mongoMigrationInit },
    } as any;

    try {
      (env as any).ENFYRA_PREFLIGHT = true;
      await phaseReloadRepair({
        runtimeReloadAuditService: { markInterruptedReloadsFailed },
      } as any);
      await phasePublishActivatedSnapshots(publishCradle);
      await phaseDeferredParallel(deferredCradle);

      expect(markInterruptedReloadsFailed).not.toHaveBeenCalled();
      expect(commitPublication).not.toHaveBeenCalled();
      expect(activateSnapshots).toHaveBeenCalledTimes(1);
      expect(fileCleanupInit).not.toHaveBeenCalled();
      expect(sessionCleanupInit).not.toHaveBeenCalled();
      expect(userRevocationInit).toHaveBeenCalledTimes(1);
      expect(patVerifierInit).toHaveBeenCalledTimes(1);
      expect(oauthExchangeInit).toHaveBeenCalledTimes(1);
      expect(mongoMigrationInit).toHaveBeenCalledTimes(1);

      (env as any).ENFYRA_PREFLIGHT = false;
      await phaseReloadRepair({
        runtimeReloadAuditService: { markInterruptedReloadsFailed },
      } as any);
      await phasePublishActivatedSnapshots(publishCradle);
      await phaseDeferredParallel(deferredCradle);

      expect(markInterruptedReloadsFailed).toHaveBeenCalledTimes(1);
      expect(commitPublication).toHaveBeenCalledTimes(1);
      expect(fileCleanupInit).toHaveBeenCalledTimes(1);
      expect(sessionCleanupInit).toHaveBeenCalledTimes(1);
    } finally {
      (env as any).ENFYRA_PREFLIGHT = prev;
    }
  });

  it('bounds FlowExecutionQueueService.onDestroy worker.close with timeout and force close', async () => {
    vi.useFakeTimers();
    try {
      const workerClose = vi.fn(
        (force?: boolean) =>
          force
            ? Promise.resolve()
            : new Promise<void>(() => undefined),
      );
      const disableDelay = vi.fn();
      const fakeQueue: any = {
        worker: { close: workerClose },
        tuneInterval: setInterval(() => undefined, 60_000),
        flowWorkerEventLoopDelay: { disable: disableDelay },
        logger: { warn: vi.fn() },
      };

      const destroyPromise =
        FlowExecutionQueueService.prototype.onDestroy.call(fakeQueue);
      expect(disableDelay).toHaveBeenCalledTimes(1);
      expect(fakeQueue.tuneInterval).toBeUndefined();
      expect(fakeQueue.worker).toBeUndefined();

      await vi.advanceTimersByTimeAsync(4100);
      await destroyPromise;

      expect(workerClose).toHaveBeenNthCalledWith(1);
      expect(workerClose).toHaveBeenNthCalledWith(2, true);
      expect(fakeQueue.logger.warn).toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('orders signals, flow queue, readiness flag, and bounded shutdown timeouts in main.ts', () => {
    const mainSource = readFileSync(
      resolve(__dirname, '../../src/main.ts'),
      'utf8',
    );
    expect(mainSource).toContain('const HTTP_DRAIN_TIMEOUT_MS = 5000;');
    expect(mainSource).toContain('const SHUTDOWN_TIMEOUT_MS = 8000;');
    expect(mainSource).toContain('const FATAL_LOG_FLUSH_TIMEOUT_MS = 3000;');
    expect(mainSource.indexOf("for (const sig of ['SIGINT', 'SIGTERM']")).toBeLessThan(
      mainSource.indexOf('await runWithStartupOutput('),
    );
    expect(mainSource.indexOf("label: 'listening for HTTP'")).toBeLessThan(
      mainSource.indexOf("label: 'starting flow queue'"),
    );
    expect(mainSource.indexOf('server.listen(')).toBeLessThan(
      mainSource.indexOf('startupComplete = true;'),
    );
    expect(mainSource).toContain('env.ENFYRA_PREFLIGHT');
  });
});
