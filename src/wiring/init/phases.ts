import type { Cradle } from '../cradle';

type StoragePhaseCradle = Pick<
  Cradle,
  | 'mongoService'
  | 'databaseConfigService'
  | 'replicationManager'
  | 'knexService'
  | 'sqlPoolClusterCoordinatorService'
>;
type RedisPhaseCradle = Pick<
  Cradle,
  'redisPubSubService' | 'runtimeNamespaceLifecycleService'
>;
type SagaPhaseCradle = Pick<Cradle, 'mongoSagaCoordinator'>;
type ProvisionPhaseCradle = Pick<Cradle, 'provisionService'>;
type FirstRunPhaseCradle = Pick<Cradle, 'firstRunInitializer'>;
type ReloadRepairPhaseCradle = Pick<Cradle, 'runtimeReloadAuditService'>;
type CoreCachePhaseCradle = Pick<
  Cradle,
  | 'cacheOrchestratorService'
  | 'runtimeRegistryService'
  | 'metadataCacheService'
  | 'sharedHelperCacheService'
  | 'eventEmitter'
  | 'repoRegistryService'
>;
type RuntimeSideEffectPhaseCradle = Pick<
  Cradle,
  'websocketRuntimeService' | 'packageRuntimeService'
>;
type ParallelCacheReloadPhaseCradle = Pick<
  Cradle,
  | 'routeCacheService'
  | 'fieldPermissionCacheBuilder'
  | 'columnRuleCacheBuilder'
  | 'settingCacheService'
  | 'storageConfigCacheBuilder'
  | 'oauthConfigCacheBuilder'
  | 'corsOriginCacheBuilder'
  | 'websocketCacheBuilder'
  | 'flowCacheBuilder'
  | 'packageCacheService'
  | 'folderTreeCacheService'
  | 'guardCacheBuilder'
  | 'gqlDefinitionCacheService'
  | 'sqlFunctionService'
>;
type ActivatedSnapshotPhaseCradle = Pick<
  Cradle,
  | 'runtimeRegistryService'
  | 'redisRuntimeCacheStore'
  | 'metadataCacheService'
  | 'routeCacheService'
  | 'fieldPermissionCacheBuilder'
  | 'columnRuleCacheBuilder'
  | 'settingCacheService'
  | 'storageConfigCacheBuilder'
  | 'oauthConfigCacheBuilder'
  | 'corsOriginCacheBuilder'
  | 'websocketCacheBuilder'
  | 'flowCacheBuilder'
  | 'packageCacheService'
  | 'sharedHelperCacheService'
  | 'folderTreeCacheService'
  | 'guardCacheBuilder'
  | 'gqlDefinitionCacheService'
>;
type FlowAndGraphqlPhaseCradle = Pick<
  Cradle,
  | 'flowRuntimeService'
  | 'flowTriggerDispatcherService'
  | 'graphqlService'
  | 'eventEmitter'
>;
type DeferredPhaseCradle = Pick<
  Cradle,
  | 'fileCleanupService'
  | 'sessionCleanupService'
  | 'userRevocationService'
  | 'patVerifierService'
  | 'oauthExchangeCodeService'
  | 'mongoPhysicalMigrationService'
>;
type ReadyPhaseCradle = Pick<
  Cradle,
  | 'runtimeNamespaceLifecycleService'
  | 'runtimeSchemaJournalService'
  | 'eventEmitter'
>;
import { ensureDatabaseExists } from '../../engines/knex';
import {
  CACHE_EVENTS,
  CACHE_IDENTIFIERS,
} from '../../shared/utils/cache-events.constants';
import { env } from '../../env';
import { Logger } from '../../shared/logger';

const logger = new Logger('Init');

export async function runInitStep(
  label: string,
  callback: () => Promise<unknown> | unknown,
): Promise<void> {
  const start = Date.now();
  logger.log(`Init step started: ${label}`);
  try {
    await callback();
    logger.log(`Init step completed: ${label} (${Date.now() - start}ms)`);
  } catch (error) {
    logger.error(`Init step failed: ${label}`, error);
    throw error;
  }
}

// ── Bootstrap phases ──────────────────────────────────────────────

export async function phaseStorageEngines(
  c: StoragePhaseCradle,
): Promise<void> {
  await runInitStep('mongoService.init', () => c.mongoService.init());
  await runInitStep('ensureDatabaseExists', async () => {
    const dbType = c.databaseConfigService.getDbType();
    if (dbType === 'mysql' || dbType === 'postgres') {
      await ensureDatabaseExists();
    }
  });
  await runInitStep('replicationManager.init', () =>
    c.replicationManager.init(),
  );
  await runInitStep('knexService.init', () => c.knexService.init());
  await runInitStep('sqlPoolClusterCoordinatorService.init', () =>
    c.sqlPoolClusterCoordinatorService.init(),
  );
}

export async function phaseRedisAndNamespace(
  c: RedisPhaseCradle,
): Promise<void> {
  await runInitStep('redisPubSubService.init', () =>
    c.redisPubSubService.init(),
  );
  await runInitStep('runtimeNamespaceLifecycleService.init', () =>
    c.runtimeNamespaceLifecycleService.init(),
  );
}

export async function phaseSaga(c: SagaPhaseCradle): Promise<void> {
  await runInitStep('mongoSagaCoordinator.init', () =>
    c.mongoSagaCoordinator.init(),
  );
}

export async function phaseProvisionGate(
  c: ProvisionPhaseCradle,
): Promise<void> {
  await runInitStep('provisionService.waitForDatabase', () =>
    c.provisionService.waitForDatabase(),
  );
  await runInitStep('provisionService.recoverJournals', () =>
    c.provisionService.recoverJournals(),
  );
}

export async function phaseFirstRun(c: FirstRunPhaseCradle): Promise<void> {
  await runInitStep('firstRunInitializer', async () => {
    if (await c.firstRunInitializer.isNeeded()) {
      await c.firstRunInitializer.run();
    }
  });
}

// ── Runtime phases ────────────────────────────────────────────────

export async function phaseReloadRepair(
  c: ReloadRepairPhaseCradle,
): Promise<void> {
  if (env.ENFYRA_PREFLIGHT) {
    logger.log('Preflight mode: skipping interrupted reload repair');
    return;
  }
  await runInitStep('runtimeReloadAuditService.repairInterruptedReloads', () =>
    c.runtimeReloadAuditService.markInterruptedReloadsFailed(
      'Runtime reload was interrupted by process restart before activation',
    ),
  );
}

export async function phaseCoreCaches(c: CoreCachePhaseCradle): Promise<void> {
  await runInitStep('cacheOrchestratorService.init', () =>
    c.cacheOrchestratorService.init(),
  );
  await runInitStep('runtimeRegistryService.init', () =>
    c.runtimeRegistryService.init(),
  );
  await runInitStep('metadataCacheService.reload', () =>
    c.metadataCacheService.reload(),
  );
  await runInitStep('sharedHelperCacheService.reload', () =>
    c.sharedHelperCacheService.reload(),
  );
  await runInitStep('runtimeRegistryService.publishHelpers', () =>
    c.runtimeRegistryService.publishFromCache(
      CACHE_IDENTIFIERS.HELPER,
      c.sharedHelperCacheService,
    ),
  );
  c.eventEmitter.emit(CACHE_EVENTS.METADATA_LOADED);
  logger.log('Init event emitted: METADATA_LOADED');
  await runInitStep('repoRegistryService.rebuildFromMetadata', () =>
    c.repoRegistryService.rebuildFromMetadata(c.metadataCacheService),
  );
}

export async function phaseRuntimeSideEffects(
  c: RuntimeSideEffectPhaseCradle,
): Promise<void> {
  await runInitStep('websocketRuntimeService.init', () =>
    c.websocketRuntimeService.init(),
  );
  await runInitStep('packageRuntimeService.init', () =>
    c.packageRuntimeService.init(),
  );
}

export async function phaseParallelCacheReload(
  c: ParallelCacheReloadPhaseCradle,
): Promise<void> {
  const results = await Promise.allSettled([
    runInitStep('routeCacheService.reload', () => c.routeCacheService.reload()),
    runInitStep('fieldPermissionCacheBuilder.reload', () =>
      c.fieldPermissionCacheBuilder.reload(),
    ),
    runInitStep('columnRuleCacheBuilder.reload', () =>
      c.columnRuleCacheBuilder.reload(),
    ),
    runInitStep('settingCacheService.reload', () =>
      c.settingCacheService.reload(),
    ),
    runInitStep('storageConfigCacheBuilder.reload', () =>
      c.storageConfigCacheBuilder.reload(),
    ),
    runInitStep('oauthConfigCacheBuilder.reload', () =>
      c.oauthConfigCacheBuilder.reload(),
    ),
    runInitStep('corsOriginCacheBuilder.reload', () =>
      c.corsOriginCacheBuilder.reload(),
    ),
    runInitStep('websocketCacheBuilder.reload', () =>
      c.websocketCacheBuilder.reload(),
    ),
    runInitStep('flowCacheBuilder.reload', () => c.flowCacheBuilder.reload()),
    runInitStep('packageCacheService.reload', () =>
      c.packageCacheService.reload(),
    ),
    runInitStep('folderTreeCacheService.reload', () =>
      c.folderTreeCacheService.reload(),
    ),
    runInitStep('guardCacheBuilder.reload', () => c.guardCacheBuilder.reload()),
    runInitStep('gqlDefinitionCacheService.reload', () =>
      c.gqlDefinitionCacheService.reload(),
    ),
    runInitStep('sqlFunctionService.installExtensions', () =>
      c.sqlFunctionService.installExtensions(),
    ),
  ]);
  const failure = results.find(result => result.status === 'rejected');
  if (failure?.status === 'rejected') throw failure.reason;
}

export async function phasePublishActivatedSnapshots(
  c: ActivatedSnapshotPhaseCradle,
): Promise<void> {
  await runInitStep('runtimeRegistryService.publishInitialCaches', async () => {
    const runtimeRegistry = c.runtimeRegistryService;
    const entries = [
      [CACHE_IDENTIFIERS.METADATA, c.metadataCacheService],
      [CACHE_IDENTIFIERS.HELPER, c.sharedHelperCacheService],
      [CACHE_IDENTIFIERS.ROUTE, c.routeCacheService],
      [CACHE_IDENTIFIERS.FIELD_PERMISSION, c.fieldPermissionCacheBuilder],
      [CACHE_IDENTIFIERS.COLUMN_RULE, c.columnRuleCacheBuilder],
      [CACHE_IDENTIFIERS.SETTING, c.settingCacheService],
      [CACHE_IDENTIFIERS.STORAGE, c.storageConfigCacheBuilder],
      [CACHE_IDENTIFIERS.OAUTH_CONFIG, c.oauthConfigCacheBuilder],
      [CACHE_IDENTIFIERS.CORS_ORIGIN, c.corsOriginCacheBuilder],
      [CACHE_IDENTIFIERS.WEBSOCKET, c.websocketCacheBuilder],
      [CACHE_IDENTIFIERS.FLOW, c.flowCacheBuilder],
      [CACHE_IDENTIFIERS.PACKAGE, c.packageCacheService],
      [CACHE_IDENTIFIERS.FOLDER_TREE, c.folderTreeCacheService],
      [CACHE_IDENTIFIERS.GUARD, c.guardCacheBuilder],
      [CACHE_IDENTIFIERS.GRAPHQL, c.gqlDefinitionCacheService],
    ] as const;
    if (runtimeRegistry.stageSnapshotFromCache && runtimeRegistry.activateSnapshots) {
      const snapshots = [];
      for (const [identifier, service] of entries) {
        snapshots.push(await runtimeRegistry.stageSnapshotFromCache(identifier, service));
      }
      if (!env.ENFYRA_PREFLIGHT) {
        await c.redisRuntimeCacheStore.commitPublication();
      }
      runtimeRegistry.activateSnapshots(snapshots);
    } else {
      if (!env.ENFYRA_PREFLIGHT) {
        await c.redisRuntimeCacheStore.commitPublication();
      }
      for (const [identifier, service] of entries) {
        await runtimeRegistry.publishFromCache(identifier, service);
      }
    }
  });
}

export async function phaseFlowAndGraphql(
  c: FlowAndGraphqlPhaseCradle,
): Promise<void> {
  await runInitStep('flowRuntimeService.init', () =>
    c.flowRuntimeService.init(),
  );
  await runInitStep('flowTriggerDispatcherService.init', () =>
    c.flowTriggerDispatcherService.init(),
  );
  await runInitStep('graphqlService.reloadSchema', () =>
    typeof (c.graphqlService as { markSchemaDirty?: () => Promise<void> }).markSchemaDirty === 'function'
      ? (c.graphqlService as { markSchemaDirty: () => Promise<void> }).markSchemaDirty()
      : c.graphqlService.reloadSchema(),
  );
  c.eventEmitter.emit(CACHE_EVENTS.GRAPHQL_LOADED);
  logger.log('Init event emitted: GRAPHQL_LOADED');
}

export async function phaseDeferredParallel(
  c: DeferredPhaseCradle,
): Promise<void> {
  const tasks: Array<Promise<void>> = [
    runInitStep('userRevocationService.init', () =>
      c.userRevocationService.init(),
    ),
    runInitStep('patVerifierService.init', () => c.patVerifierService.init()),
    runInitStep('oauthExchangeCodeService.init', () =>
      c.oauthExchangeCodeService.init(),
    ),
  ];
  if (!env.ENFYRA_PREFLIGHT) {
    tasks.push(
      runInitStep('mongoPhysicalMigrationService.init', () =>
        c.mongoPhysicalMigrationService.init(),
      ),
      runInitStep('fileCleanupService.init', () => c.fileCleanupService.init()),
      runInitStep('sessionCleanupService.init', () =>
        c.sessionCleanupService.init(),
      ),
    );
  }
  await Promise.all(tasks);
}

export async function phaseReady(c: ReadyPhaseCradle): Promise<void> {
  await runInitStep(
    'runtimeNamespaceLifecycleService.renewReadyNamespace',
    () => c.runtimeNamespaceLifecycleService.renewCurrentNamespaceKeys(),
  );
  await runInitStep(
    'runtimeSchemaJournalService.completeRecoveredActivations',
    () => c.runtimeSchemaJournalService.completeRecoveredActivations(),
  );
  c.eventEmitter.emit(CACHE_EVENTS.SYSTEM_READY);
  logger.log('Init event emitted: SYSTEM_READY');
}
