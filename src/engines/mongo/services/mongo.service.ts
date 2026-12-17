import type {
  Db,
  Collection,
  Document,
  ClientSession,
} from 'mongodb';
import {
  MongoClient,
  ObjectId,
} from '../../../shared/utils/mongo-object-id.util';
import { randomUUID } from 'crypto';
import { appendFileSync, mkdirSync } from 'fs';
import { dirname } from 'path';
import { AsyncLocalStorage } from 'async_hooks';
import type { Cradle } from '../../../container';
import { Logger } from '../../../shared/logger';
import { EnvService, DatabaseConfigService } from '../../../shared/services';
import { RuntimeRegistryService } from '../../cache';
import { MongoRelationManagerService } from './mongo-relation-manager.service';
import { MongoHookManagerService } from './mongo-hook-manager.service';
import type { MongoSagaSession } from './mongo-saga-session';
import type { ISagaOptions } from './mongo-saga.types';
import { mongoTopologySupportsNativeTransactions } from '../utils/mongo-native-transaction-topology.util';
import {
  coerceMongoLongWriteValue,
  isMongoLongColumnType,
} from '../utils/mongo-long-write.util';
import {
  buildMongoWritableFieldSet,
  getMongoStoredRelationField,
} from '../utils/mongo-physical-schema-contract';
import { BadRequestException, DatabaseException } from '../../../domain/exceptions';
import type { MongoHookContext } from '../types/mongo-hook.types';
import { isGeneratedScriptPersistenceField } from '../../../shared/utils/script-persistence-contract.util';
import {
  coerceTemporalContractValue,
  isTemporalColumnType,
  resolveTemporalDefaultValue,
} from '../../../shared/utils/temporal-write.util';
import {
  decryptResultFields,
  encryptRecordFields,
} from '../../../shared/utils/encrypted-field.util';
import { getIoAbortSignal } from '@enfyra/kernel';

export type MongoTransactionScope =
  | {
      kind: 'native';
      bundle: { session: ClientSession; logicalTxId: string };
    }
  | { kind: 'saga'; session: MongoSagaSession };

export class MongoService {
  private client!: MongoClient;
  private db!: Db;
  private readonly logger = new Logger(MongoService.name);
  private readonly envService: EnvService;
  private readonly databaseConfigService: DatabaseConfigService;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly mongoRelationManagerService: MongoRelationManagerService;
  private readonly mongoHookManagerService: MongoHookManagerService;
  private readonly lazyRef: Cradle;
  private readonly sagaTraceFile: string | undefined;

  private readonly policyContext = new AsyncLocalStorage<{
    check: (
      tableName: string,
      operation: 'create' | 'update' | 'delete',
      data: any,
    ) => Promise<void>;
  }>();
  private readonly fieldPermissionContext = new AsyncLocalStorage<{
    check: (
      tableName: string,
      action: 'create' | 'update',
      data: any,
    ) => Promise<void>;
  }>();
  private nativeMultiDocSupported = false;
  private readonly nativeTxBundleAls = new AsyncLocalStorage<{
    session: ClientSession;
    logicalTxId: string;
  }>();
  private readonly appTxSessionAls = new AsyncLocalStorage<MongoSagaSession>();
  private readonly scopedDbAccessAls = new AsyncLocalStorage<boolean>();
  private readonly reverseM2mTargetsCache = new WeakMap<object, Set<string>>();
  private defaultAfterSelectHook!: (
    collectionName: string,
    result: any,
    context: MongoHookContext,
  ) => Promise<any>;
  private scopedDb?: Db;

  constructor(
    deps: Partial<{
      envService: EnvService;
      databaseConfigService: DatabaseConfigService;
      runtimeRegistryService: RuntimeRegistryService;
      mongoRelationManagerService: MongoRelationManagerService;
      mongoHookManagerService: MongoHookManagerService;
      lazyRef: Cradle;
    }>,
  ) {
    this.envService = deps.envService as any;
    this.databaseConfigService = deps.databaseConfigService as any;
    this.runtimeRegistryService = deps.runtimeRegistryService as any;
    this.mongoRelationManagerService = deps.mongoRelationManagerService as any;
    this.mongoHookManagerService =
      deps.mongoHookManagerService || new MongoHookManagerService();
    this.lazyRef = deps.lazyRef as any;
    this.sagaTraceFile = process.env.MONGO_SAGA_TRACE_FILE;
    if (this.sagaTraceFile) {
      mkdirSync(dirname(this.sagaTraceFile), { recursive: true });
    }
    this.registerDefaultHooks();
  }

  getHookManager(): MongoHookManagerService {
    return this.mongoHookManagerService;
  }

  private registerDefaultHooks(): void {
    this.mongoHookManagerService.addHook(
      'beforeInsert',
      async (collectionName, data, context) => {
        const dataParsed = await this.parseJsonFields(collectionName, data);
        const dataWithDefaults = await this.applyDefaultValues(
          collectionName,
          dataParsed,
        );
        const dataWithRelations = await this.processNestedRelations(
          collectionName,
          dataWithDefaults,
        );
        context.relationData = dataWithRelations;

        const dataWithoutInverse = await this.stripInverseRelations(
          collectionName,
          dataWithRelations,
        );
        const dataStripped = await this.stripUnknownColumns(
          collectionName,
          dataWithoutInverse,
        );
        const dataWithTimestamps = this.applyTimestamps(dataStripped);

        await this.checkFieldPermission(
          collectionName,
          'create',
          dataWithTimestamps,
        );

        const dataEncrypted = await this.encryptEncryptedFields(
          collectionName,
          dataWithTimestamps,
        );

        await this.mongoRelationManagerService?.clearUniqueFKHolders(
          collectionName,
          new ObjectId(),
          dataEncrypted,
          (name) => this.collection(name),
        );

        return dataEncrypted;
      },
    );

    const cascadeAfterInsert = async (
      collectionName: string,
      result: any,
      context: MongoHookContext,
    ) => {
      await this.mongoRelationManagerService?.updateInverseRelationsOnUpdate(
        collectionName,
        context.insertedId,
        {},
        context.relationData,
        (name) => this.collection(name),
      );

      await this.mongoRelationManagerService?.writeM2mJunctionsForInsert(
        collectionName,
        context.insertedId,
        context.relationData,
        (name) => this.collection(name),
      );

      return result;
    };
    (cascadeAfterInsert as any).batchedByAfterInsertMany = true;
    this.mongoHookManagerService.addHook('afterInsert', cascadeAfterInsert);

    this.mongoHookManagerService.addHook(
      'afterInsertMany',
      async (collectionName, result, context) => {
        const entries =
          context.insertManyEntries?.map((entry) => ({
            recordId: entry.insertedId,
            data: entry.context.relationData,
          })) || [];

        await this.mongoRelationManagerService?.updateInverseRelationsOnInsertMany?.(
          collectionName,
          entries,
          (name) => this.collection(name),
        );

        await this.mongoRelationManagerService?.writeM2mJunctionsForInsertMany?.(
          collectionName,
          entries,
          (name) => this.collection(name),
        );

        return result;
      },
    );

    this.mongoHookManagerService.addHook(
      'beforeUpdate',
      async (collectionName, data, context) => {
        context.oldRecord = this.needsOldRecordForUpdate(collectionName, data)
          ? await this.collection(collectionName).findOne(
              {
                _id: context.recordId,
              } as any,
              this.ioSignal(),
            )
          : null;

        const dataParsed = await this.parseJsonFields(collectionName, data);
        const dataWithRelations = await this.processNestedRelations(
          collectionName,
          dataParsed,
        );
        context.relationData = dataWithRelations;

        const dataWithoutInverse = await this.stripInverseRelations(
          collectionName,
          dataWithRelations,
        );
        const dataStripped = await this.stripUnknownColumns(
          collectionName,
          dataWithoutInverse,
        );
        const dataWithoutNonUpdatable = await this.stripNonUpdatableFields(
          collectionName,
          dataStripped,
        );
        const dataWithTimestamp = this.applyUpdateTimestamp(
          dataWithoutNonUpdatable,
        );

        await this.checkFieldPermission(
          collectionName,
          'update',
          dataWithTimestamp,
        );

        const dataEncrypted = await this.encryptEncryptedFields(
          collectionName,
          dataWithTimestamp,
        );

        await this.mongoRelationManagerService?.clearUniqueFKHolders(
          collectionName,
          context.recordId,
          dataEncrypted,
          (name) => this.collection(name),
        );

        return dataEncrypted;
      },
    );

    this.mongoHookManagerService.addHook(
      'afterUpdate',
      async (collectionName, result, context) => {
        await this.mongoRelationManagerService?.updateInverseRelationsOnUpdate(
          collectionName,
          context.recordId,
          context.oldRecord,
          context.relationData,
          (name) => this.collection(name),
        );

        await this.mongoRelationManagerService?.writeM2mJunctionsForUpdate(
          collectionName,
          context.recordId,
          context.relationData,
          (name) => this.collection(name),
        );

        return result;
      },
    );

    this.mongoHookManagerService.addHook(
      'beforeDelete',
      async (collectionName, filter, context) => {
        const record = await this.collection(collectionName).findOne(
          filter,
          this.ioSignal(),
        );
        context.deletedRecord = record;
        if (!record) {
          return filter;
        }

        await this.mongoRelationManagerService?.cleanupInverseRelationsOnDelete(
          collectionName,
          context.recordId,
          record,
          (name) => this.collection(name),
        );

        return filter;
      },
    );

    this.defaultAfterSelectHook = async (
      collectionName: string,
      result: any,
    ) => {
      const metadata =
        this.runtimeRegistryService.lookupTableByName(collectionName);
      if (!metadata?.columns) return result;
      return decryptResultFields(result, metadata.columns);
    };
    this.mongoHookManagerService.addHook(
      'afterSelect',
      this.defaultAfterSelectHook,
    );
  }

  async runWithPolicy<T>(
    policyCheck: (
      tableName: string,
      operation: 'create' | 'update' | 'delete',
      data: any,
    ) => Promise<void>,
    callback: () => Promise<T>,
  ): Promise<T> {
    return this.policyContext.run({ check: policyCheck }, callback);
  }

  private async checkPolicy(
    tableName: string,
    operation: 'create' | 'update' | 'delete',
    data: any,
  ): Promise<void> {
    const ctx = this.policyContext.getStore();
    if (ctx) {
      await ctx.check(tableName, operation, data);
    }
  }

  async runWithFieldPermissionCheck<T>(
    checker: (
      tableName: string,
      action: 'create' | 'update',
      data: any,
    ) => Promise<void>,
    callback: () => Promise<T>,
  ): Promise<T> {
    return this.fieldPermissionContext.run({ check: checker }, callback);
  }

  getMutationContextSnapshot(): any {
    return {
      policy: this.policyContext.getStore() || null,
      fieldPermission: this.fieldPermissionContext.getStore() || null,
    };
  }

  async runWithMutationContextSnapshot<T>(
    snapshot: any,
    callback: () => Promise<T>,
  ): Promise<T> {
    const runWithFieldPermission = () => {
      if (snapshot?.fieldPermission) {
        return this.fieldPermissionContext.run(
          snapshot.fieldPermission,
          callback,
        );
      }
      return callback();
    };

    if (snapshot?.policy) {
      return await this.policyContext.run(
        snapshot.policy,
        runWithFieldPermission,
      );
    }
    return await runWithFieldPermission();
  }

  private async checkFieldPermission(
    tableName: string,
    action: 'create' | 'update',
    data: any,
  ): Promise<void> {
    const ctx = this.fieldPermissionContext.getStore();
    if (ctx) {
      await ctx.check(tableName, action, data);
    }
  }

  async init(): Promise<void> {
    if (!this.databaseConfigService.isMongoDb()) {
      return;
    }

    const uri = this.envService.get('DB_URI');

    if (!uri) {
      throw new Error('DB_URI is not defined in environment variables');
    }

    try {
      this.client = new MongoClient(uri);
      await this.client.connect();

      const dbName = this.extractDbName(uri);
      this.db = this.client.db(dbName);

      await this.refreshNativeTransactionCapability();
      await this.db.command({ ping: 1 });
      this.logger.log(`Connected to MongoDB: ${dbName}`);
    } catch (error) {
      this.logger.error('Failed to connect to MongoDB:', error);
      throw error;
    }
  }

  async onDestroy(): Promise<void> {
    if (this.client) {
      await this.client.close();
      this.logger.log('MongoDB connection closed');
    }
  }

  getRawDb(): Db {
    if (!this.db) {
      throw new Error('MongoDB is not initialized');
    }
    return this.db;
  }

  getDb(): Db {
    const db = this.getRawDb();
    if (!this.nativeTxBundleAls.getStore() && (!this.scopedDbAccessAls.getStore() || !this.isInSaga())) return db;
    if (this.scopedDb) return this.scopedDb;

    const mongoService = this;
    this.scopedDb = new Proxy(db, {
      get(target, prop) {
        if (prop === 'collection') {
          return (name: string) => mongoService.collection(name);
        }
        if (prop === 'createCollection') {
          return (name: string, options?: any) =>
            mongoService.createScopedCollection(name, options);
        }
        if (prop === 'dropCollection') {
          return (name: string, options?: any) =>
            mongoService.dropScopedCollection(name, options);
        }
        if (prop === 'command') {
          return (command: Record<string, unknown>, options?: any) =>
            mongoService.runScopedCommand(command, options);
        }
        const value = (target as any)[prop];
        return typeof value === 'function' ? value.bind(target) : value;
      },
    }) as Db;
    return this.scopedDb;
  }

  getClient(): MongoClient {
    if (!this.client) {
      throw new Error('MongoDB client is not initialized');
    }
    return this.client;
  }

  supportsNativeMultiDocumentTransactions(): boolean {
    return this.nativeMultiDocSupported;
  }

  getActiveSagaSession(): MongoSagaSession | undefined {
    return this.appTxSessionAls.getStore();
  }

  isInSaga(): boolean {
    return (
      this.nativeTxBundleAls.getStore() !== undefined ||
      this.appTxSessionAls.getStore() !== undefined
    );
  }

  shouldWrapSingleDocInSaga(
    tableName: string,
    data?: Record<string, unknown>,
    isDelete = false,
  ): boolean {
    const hooks = this.mongoHookManagerService.getHooks();
    if (isDelete) {
      if (hooks.beforeDelete.length > 1 || hooks.afterDelete.length > 0) {
        return true;
      }
      const metadata =
        this.runtimeRegistryService?.lookupTableByName(tableName);
      if (!metadata) return true;
      const relations = metadata.relations ?? [];
      if (
        relations.some(
          (r: any) => r.type === 'many-to-many' || Boolean(r.mappedBy),
        )
      ) {
        return true;
      }
      return this.hasReverseManyToManyTarget(tableName);
    }

    if (
      hooks.beforeInsert.length > 1 ||
      hooks.afterInsert.length > 1 ||
      hooks.beforeUpdate.length > 1 ||
      hooks.afterUpdate.length > 1
    ) {
      return true;
    }
    const metadata = this.runtimeRegistryService?.lookupTableByName(tableName);
    if (!metadata || !data || typeof data !== 'object') {
      return true;
    }
    const relations = metadata.relations;
    if (!relations || relations.length === 0) {
      return false;
    }

    const singleUniqueFields = this.collectSingleUniqueFields(metadata);
    for (const relation of relations) {
      const inputField = relation.propertyName;
      const storedField = getMongoStoredRelationField(relation) || inputField;
      const hasInput = inputField in data;
      const hasStored = storedField in data;
      if (!hasInput && !hasStored) continue;

      if (
        relation.type === 'many-to-many' ||
        relation.type === 'one-to-many' ||
        relation.mappedBy
      ) {
        return true;
      }

      const value = hasInput ? data[inputField] : data[storedField];
      if (
        !relation.isInverse &&
        value != null &&
        singleUniqueFields.has(storedField)
      ) {
        return true;
      }

      if (
        value !== null &&
        typeof value === 'object' &&
        !Array.isArray(value) &&
        !(value instanceof ObjectId) &&
        !(value instanceof Date)
      ) {
        const keys = Object.keys(value as Record<string, unknown>);
        if (keys.some((key) => key !== 'id' && key !== '_id')) {
          return true;
        }
      }
    }
    return false;
  }

  private collectSingleUniqueFields(metadata: any): Set<string> {
    const out = new Set<string>();
    if (!metadata?.uniques) return out;
    const uniques = Array.isArray(metadata.uniques)
      ? metadata.uniques
      : Object.values(metadata.uniques);
    for (const unique of uniques) {
      const fields = Array.isArray(unique) ? unique : [unique];
      if (fields.length === 1 && typeof fields[0] === 'string') {
        out.add(fields[0]);
      }
    }
    return out;
  }

  private buildReverseM2mTargets(allTables: any[]): Set<string> {
    const targets = new Set<string>();
    for (const table of allTables) {
      if (!table?.relations) continue;
      for (const relation of table.relations) {
        if (relation.type !== 'many-to-many') continue;
        const target = relation.targetTableName || relation.targetTable;
        if (target && target !== table.name) {
          targets.add(target);
        }
      }
    }
    return targets;
  }

  private hasReverseManyToManyTarget(tableName: string): boolean {
    const snapshot =
      typeof this.runtimeRegistryService?.getMetadata === 'function'
        ? this.runtimeRegistryService.getMetadata()
        : undefined;
    if (snapshot && typeof snapshot === 'object') {
      let cached = this.reverseM2mTargetsCache.get(snapshot);
      if (!cached) {
        const tables = Array.isArray(
          (snapshot as { tablesList?: unknown[] }).tablesList,
        )
          ? (snapshot as { tablesList: any[] }).tablesList
          : (this.runtimeRegistryService.getAllTablesMetadata?.() ?? []);
        cached = this.buildReverseM2mTargets(tables);
        this.reverseM2mTargetsCache.set(snapshot, cached);
      }
      return cached.has(tableName);
    }
    if (
      typeof this.runtimeRegistryService?.getAllTablesMetadata !== 'function'
    ) {
      return true;
    }
    const allTables = this.runtimeRegistryService.getAllTablesMetadata();
    if (!Array.isArray(allTables)) return true;
    return this.buildReverseM2mTargets(allTables).has(tableName);
  }

  private needsOldRecordForUpdate(collectionName: string, data: any): boolean {
    const hooks = this.mongoHookManagerService.getHooks();
    if (hooks.beforeUpdate.length !== 1 || hooks.afterUpdate.length !== 1) {
      return true;
    }
    const metadata =
      this.runtimeRegistryService?.lookupTableByName(collectionName);
    if (!metadata || !data || typeof data !== 'object') {
      return true;
    }
    return (metadata.relations ?? []).some((relation: any) => {
      if (relation.type === 'many-to-many' || !relation.mappedBy) return false;
      const storedField =
        getMongoStoredRelationField(relation) || relation.propertyName;
      return relation.propertyName in data || storedField in data;
    });
  }

  getCurrentSagaId(): string | undefined {
    const n = this.nativeTxBundleAls.getStore();
    if (n) {
      return n.logicalTxId;
    }
    return this.appTxSessionAls.getStore()?.txId;
  }

  async runWithLockedRecord<T>(
    _table: string,
    _id: string | number,
    callback: () => Promise<T>,
  ): Promise<T> {
    if (!this.nativeMultiDocSupported || this.appTxSessionAls.getStore()) {
      throw new BadRequestException('updateLocked requires native MongoDB transactions; standalone and application saga scopes are unsupported');
    }
    if (getIoAbortSignal()?.aborted) throw new Error('Operation aborted');
    if (this.nativeTxBundleAls.getStore()) return this.scopedDbAccessAls.run(true, callback);
    const result = await this.runInSaga(callback, {
      nativeTransactionTimeoutMs: 30000,
      scopeRawDbAccess: true,
    });
    return result.data as T;
  }

  async runInSaga<T>(
    fn: (scope: MongoTransactionScope) => Promise<T>,
    options?: {
      throwOnFailure?: boolean;
      forceApplicationTransaction?: boolean;
      scopeRawDbAccess?: boolean;
      sagaOptions?: ISagaOptions;
      nativeTransactionTimeoutMs?: number;
    },
  ): Promise<{
    success: boolean;
    data?: T;
    error?: unknown;
    txId: string;
    rollbackResult?: unknown;
    stats?: unknown;
  }> {
    const throwOnFailure = options?.throwOnFailure !== false;
    if (
      this.nativeMultiDocSupported &&
      options?.forceApplicationTransaction !== true
    ) {
      const logicalTxId = `tx-${randomUUID()}`;
      const session = this.client.startSession();
      try {
        let dataOut: T | undefined;
        await session.withTransaction(async () => {
          const bundle = { session, logicalTxId };
          dataOut = await this.nativeTxBundleAls.run(bundle, () =>
            this.runWithScopedDbAccess(options, () =>
              fn({ kind: 'native', bundle }),
            ),
          );
        }, options?.nativeTransactionTimeoutMs === undefined ? undefined : {
          timeoutMS: options.nativeTransactionTimeoutMs,
        });
        return { success: true, data: dataOut as T, txId: logicalTxId };
      } catch (error) {
        if (throwOnFailure) {
          throw error;
        }
        return { success: false, error, txId: logicalTxId };
      } finally {
        await session.endSession();
      }
    }
    const sagaCoordinator = this.lazyRef.mongoSagaCoordinator;
    if (!sagaCoordinator) {
      throw new Error(
        'MongoSagaCoordinator is required when native multi-document transactions are not available',
      );
    }
    const execResult = await sagaCoordinator.execute(
      (tx) =>
        this.appTxSessionAls.run(tx, () =>
          this.runWithScopedDbAccess(options, () =>
            fn({ kind: 'saga', session: tx }),
          ),
        ),
      options?.sagaOptions,
    );
    if (throwOnFailure && !execResult.success) {
      const err = execResult.error;
      if (err instanceof Error) {
        throw err;
      }
      throw new DatabaseException(
        typeof err === 'string' ? err : 'Application transaction failed',
        { txId: execResult.txId },
      );
    }
    return execResult;
  }

  private runWithScopedDbAccess<T>(
    options: { scopeRawDbAccess?: boolean } | undefined,
    callback: () => Promise<T>,
  ): Promise<T> {
    if (options?.scopeRawDbAccess !== true) return callback();
    return this.scopedDbAccessAls.run(true, callback);
  }

  ioSignalPublic(): any {
    const signal = getIoAbortSignal();
    if (signal?.aborted) throw new Error('Operation aborted');
    return signal ? { signal } : {};
  }

  private ioSignal(): any {
    return this.ioSignalPublic();
  }

  private createScopedCollection(name: string, options?: any): Promise<any> {
    const native = this.nativeTxBundleAls.getStore();
    if (native) {
      return this.getRawDb().createCollection(name, {
        ...options,
        session: native.session,
      });
    }
    const saga = this.appTxSessionAls.getStore();
    if (saga) return saga.createCollection(name, options);
    return this.getRawDb().createCollection(name, options);
  }

  private dropScopedCollection(name: string, options?: any): Promise<boolean> {
    const native = this.nativeTxBundleAls.getStore();
    if (native) {
      return this.getRawDb().dropCollection(name, {
        ...options,
        session: native.session,
      });
    }
    const saga = this.appTxSessionAls.getStore();
    if (saga) return saga.dropCollection(name);
    return this.getRawDb().dropCollection(name, options);
  }

  private runScopedCommand(
    command: Record<string, unknown>,
    options?: any,
  ): Promise<any> {
    const collectionName = command.collMod;
    const saga = this.appTxSessionAls.getStore();
    if (saga && typeof collectionName === 'string') {
      const { collMod: _collMod, ...modifyOptions } = command;
      return saga.modifyCollection(collectionName, modifyOptions);
    }
    const native = this.nativeTxBundleAls.getStore();
    return this.getRawDb().command(command, {
      ...options,
      ...(native ? { session: native.session } : {}),
    });
  }

  async runWithTransactionScope<T>(
    scope: MongoTransactionScope,
    callback: () => Promise<T>,
  ): Promise<T> {
    if (scope.kind === 'native') {
      return await this.nativeTxBundleAls.run(scope.bundle, callback);
    }
    return await this.appTxSessionAls.run(scope.session, callback);
  }

  private async refreshNativeTransactionCapability(): Promise<void> {
    if (!this.client || !this.db) {
      return;
    }
    if (process.env.MONGO_FORCE_APP_TRANSACTION === '1') {
      this.nativeMultiDocSupported = false;
      this.logger.log(
        'MongoDB: MONGO_FORCE_APP_TRANSACTION=1, using application-level transactions',
      );
      return;
    }
    try {
      const hello = await this.db.admin().command({ hello: 1 });
      if (mongoTopologySupportsNativeTransactions(hello)) {
        this.nativeMultiDocSupported = true;
        const h = hello as Record<string, unknown>;
        if (typeof h.setName === 'string' && h.setName.length > 0) {
          this.logger.log(
            'MongoDB: replica set detected (hello.setName), native multi-document transactions enabled',
          );
        } else {
          this.logger.log(
            'MongoDB: mongos detected (hello.msg=isdbgrid), native multi-document transactions enabled',
          );
        }
        return;
      }
    } catch {}
    const probeSession = this.client.startSession();
    try {
      probeSession.startTransaction();
      await this.db
        .collection('__enfyra_native_tx_probe')
        .findOne({}, { session: probeSession });
      await probeSession.abortTransaction();
      this.nativeMultiDocSupported = true;
      this.logger.log('MongoDB: native transaction probe succeeded');
    } catch {
      try {
        if (probeSession.inTransaction()) {
          await probeSession.abortTransaction();
        }
      } catch {}
      this.nativeMultiDocSupported = false;
      this.logger.log(
        'MongoDB: native transactions unavailable, using application-level transactions',
      );
    } finally {
      await probeSession.endSession();
    }
  }

  collection<T extends Document = Document>(name: string): Collection<T> {
    const nativeCtx = this.nativeTxBundleAls.getStore();
    if (nativeCtx) {
      return new NativeSessionCollection(
        this.getRawDb().collection<T>(name),
        nativeCtx.session,
      ) as unknown as Collection<T>;
    }
    if (this.appTxSessionAls.getStore()) {
      return new SagaCollection(name, this) as unknown as Collection<T>;
    }
    return this.getRawDb().collection<T>(name);
  }

  async applyDefaultValues(tableName: string, data: any): Promise<any> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata || !metadata.columns) {
      return data;
    }

    const result = { ...data };

    for (const column of metadata.columns) {
      if (result[column.name] !== undefined && result[column.name] !== null) {
        continue;
      }

      if (column.defaultValue !== undefined && column.defaultValue !== null) {
        let resolved: unknown;
        if (typeof column.defaultValue === 'string') {
          try {
            resolved = JSON.parse(column.defaultValue);
          } catch {
            resolved = column.defaultValue;
          }
        } else {
          resolved = column.defaultValue;
        }
        result[column.name] = isTemporalColumnType(column.type)
          ? coerceTemporalContractValue(
              resolveTemporalDefaultValue(resolved, column.type),
              column.type,
            )
          : resolved;
      }
    }

    return result;
  }

  async parseJsonFields(tableName: string, data: any): Promise<any> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata || !metadata.columns) {
      return data;
    }

    const result = { ...data };

    for (const column of metadata.columns) {
      const fieldName = column.name;
      const fieldValue = result[fieldName];

      if (fieldValue === undefined || fieldValue === null) {
        continue;
      }

      if (isMongoLongColumnType(column.type)) {
        result[fieldName] = coerceMongoLongWriteValue(fieldValue);
        continue;
      }

      if (
        column.type === 'object' ||
        column.type === 'simple-json' ||
        column.type === 'json'
      ) {
        if (typeof fieldValue === 'string') {
          try {
            result[fieldName] = JSON.parse(fieldValue);
          } catch (error: any) {
            this.logger.warn(
              `Failed to parse JSON field '${fieldName}': ${error.message}`,
            );
          }
        }
      }
    }

    return result;
  }

  applyTimestamps(data: any | any[]): any | any[] {
    return MongoService.applyTimestampsStatic(data);
  }

  static applyTimestampsStatic(data: any | any[]): any | any[] {
    const now = new Date();

    if (Array.isArray(data)) {
      return data.map((record) => {
        const {
          id: _id,
          createdAt: _ca,
          updatedAt: _ua,
          ...cleanRecord
        } = record;
        return {
          ...cleanRecord,
          createdAt: now,
          updatedAt: now,
        };
      });
    } else {
      const { id: _id, createdAt: _ca, updatedAt: _ua, ...cleanData } = data;
      return {
        ...cleanData,
        createdAt: now,
        updatedAt: now,
      };
    }
  }

  async stripInverseRelations(tableName: string, data: any): Promise<any> {
    return this.mongoRelationManagerService.stripInverseRelations(
      tableName,
      data,
    );
  }

  async insertOne(collectionName: string, data: any): Promise<any> {
    const collection = this.collection(collectionName);
    const context: MongoHookContext = {
      collectionName,
      operation: 'insert',
      originalData: data,
    };
    const processedData = await this.mongoHookManagerService.runHooks(
      'beforeInsert',
      collectionName,
      data,
      context,
    );

    let result;
    let insertedId;
    try {
      result = await collection.insertOne(processedData, this.ioSignal());
      insertedId = result.insertedId;
      context.insertedId = insertedId;
    } catch (err: any) {
      const errorMessage = err.errInfo?.details?.details
        ? JSON.stringify(err.errInfo.details.details, null, 2)
        : err.errInfo
          ? JSON.stringify(err.errInfo, null, 2)
          : err.message || 'Unknown validation error';

      console.error(
        `[insertOne] Validation error for ${collectionName}:`,
        errorMessage,
      );

      const validationError = new Error(
        `MongoDB validation failed for ${collectionName}: ${errorMessage}`,
      );
      (validationError as any).errInfo = err.errInfo;
      throw validationError;
    }

    const hookResult = await this.mongoHookManagerService.runHooks(
      'afterInsert',
      collectionName,
      {
        ...processedData,
        _id: insertedId,
      },
      context,
    );

    return hookResult;
  }

  async insertManyWithCascade(
    collectionName: string,
    rows: any[],
  ): Promise<any[]> {
    const totalStart = performance.now();
    if (rows.length === 0) {
      return [];
    }

    if (!this.isInSaga() && this.client) {
      const result = await this.runInSaga(() =>
        this.insertManyWithCascade(collectionName, rows),
      );
      return result.data || [];
    }

    const collection = this.collection(collectionName);
    let processedRows: any[];
    let rowContexts: MongoHookContext[];

    const beforeHooksStart = performance.now();
    const fastPrepared = await this.prepareSimpleInsertManyRows(
      collectionName,
      rows,
    );
    if (fastPrepared) {
      processedRows = fastPrepared.processedRows;
      rowContexts = fastPrepared.rowContexts;
    } else {
      processedRows = [];
      rowContexts = [];
      for (const row of rows) {
        const context: MongoHookContext = {
          collectionName,
          operation: 'insert',
          originalData: row,
        };
        const processedData = await this.mongoHookManagerService.runHooks(
          'beforeInsert',
          collectionName,
          row,
          context,
        );
        rowContexts.push(context);
        processedRows.push({
          ...processedData,
          _id:
            processedData._id instanceof ObjectId
              ? processedData._id
              : new ObjectId(),
        });
      }
    }
    this.traceSaga('mongo_insert_many_before_hooks', {
      collectionName,
      count: rows.length,
      durationMs: Math.round(performance.now() - beforeHooksStart),
    });

    const insertStart = performance.now();
    try {
      await collection.insertMany(processedRows as any, this.ioSignal());
    } catch (err: any) {
      if (err?.code !== 121 && !err?.errInfo) {
        throw err;
      }
      const errorMessage = err.errInfo?.details?.details
        ? JSON.stringify(err.errInfo.details.details, null, 2)
        : err.errInfo
          ? JSON.stringify(err.errInfo, null, 2)
          : err.message || 'Unknown validation error';

      console.error(
        `[insertManyWithCascade] Validation error for ${collectionName}:`,
        errorMessage,
      );

      const validationError = new Error(
        `MongoDB validation failed for ${collectionName}: ${errorMessage}`,
      );
      (validationError as any).errInfo = err.errInfo;
      (validationError as any).code = err.code;
      throw validationError;
    }
    this.traceSaga('mongo_insert_many_collection', {
      collectionName,
      count: rows.length,
      durationMs: Math.round(performance.now() - insertStart),
    });

    const entries = processedRows.map((row, index) => {
      const insertedId = row._id;
      const context = rowContexts[index];
      if (context === undefined) {
        throw new Error(
          `Missing insert hook context for ${collectionName} row ${index}`,
        );
      }
      context.insertedId = insertedId;
      return {
        insertedId,
        data: row,
        context,
      };
    });

    const batchContext: MongoHookContext = {
      collectionName,
      operation: 'insert',
      originalData: rows,
      insertedIds: entries.map((entry) => entry.insertedId),
      insertManyEntries: entries,
    };

    const afterHooksStart = performance.now();
    await this.mongoHookManagerService.runHooks(
      'afterInsertMany',
      collectionName,
      entries.map((entry) => entry.data),
      batchContext,
    );
    this.traceSaga('mongo_insert_many_after_many_hooks', {
      collectionName,
      count: rows.length,
      durationMs: Math.round(performance.now() - afterHooksStart),
    });

    const hooks = this.mongoHookManagerService.getHooks();
    const regularAfterInsertHooks = hooks.afterInsert.filter(
      (hook: any) => hook.batchedByAfterInsertMany !== true,
    );

    if (regularAfterInsertHooks.length > 0) {
      const regularHooksStart = performance.now();
      for (const entry of entries) {
        for (const hook of regularAfterInsertHooks) {
          await hook(collectionName, entry.data, entry.context);
        }
      }
      this.traceSaga('mongo_insert_many_regular_after_hooks', {
        collectionName,
        count: rows.length,
        durationMs: Math.round(performance.now() - regularHooksStart),
      });
    }

    this.traceSaga('mongo_insert_many_total', {
      collectionName,
      count: rows.length,
      durationMs: Math.round(performance.now() - totalStart),
    });
    return entries.map((entry) => entry.data);
  }

  private async prepareSimpleInsertManyRows(
    collectionName: string,
    rows: any[],
  ): Promise<{
    processedRows: any[];
    rowContexts: MongoHookContext[];
  } | null> {
    const hooks = this.mongoHookManagerService.getHooks();
    if (hooks.beforeInsert.length !== 1) {
      return null;
    }
    const fieldPermission = this.fieldPermissionContext.getStore();

    const metadata =
      this.runtimeRegistryService.lookupTableByName(collectionName);
    const columns = metadata?.columns || [];
    const relations = metadata?.relations || [];
    const validFields = metadata ? buildMongoWritableFieldSet(metadata) : null;
    const now = new Date();
    const processedRows: any[] = [];
    const rowContexts: MongoHookContext[] = [];
    const referencesByTarget = new Map<string, Map<string, ObjectId>>();

    for (const row of rows) {
      const context: MongoHookContext = {
        collectionName,
        operation: 'insert',
        originalData: row,
      };
      let result = { ...row };

      for (const column of columns) {
        const fieldName = column.name;
        const fieldValue = result[fieldName];
        if (fieldValue === undefined || fieldValue === null) {
          continue;
        }
        if (isMongoLongColumnType(column.type)) {
          result[fieldName] = coerceMongoLongWriteValue(fieldValue);
          continue;
        }
        if (isTemporalColumnType(column.type)) {
          result[fieldName] = coerceTemporalContractValue(fieldValue, column.type);
          continue;
        }
        if (
          (column.type === 'object' ||
            column.type === 'simple-json' ||
            column.type === 'json') &&
          typeof fieldValue === 'string'
        ) {
          try {
            result[fieldName] = JSON.parse(fieldValue);
          } catch (error: any) {
            this.logger.warn(
              `Failed to parse JSON field '${fieldName}': ${error.message}`,
            );
          }
        }
      }

      for (const column of columns) {
        if (result[column.name] !== undefined && result[column.name] !== null) {
          continue;
        }
        if (column.defaultValue === undefined || column.defaultValue === null) {
          continue;
        }
        if (typeof column.defaultValue === 'string') {
          try {
            result[column.name] = JSON.parse(column.defaultValue);
          } catch {
            result[column.name] = column.defaultValue;
          }
        } else {
          result[column.name] = column.defaultValue;
        }
        if (isTemporalColumnType(column.type)) {
          result[column.name] = coerceTemporalContractValue(
            resolveTemporalDefaultValue(result[column.name], column.type, now),
            column.type,
          );
        }
      }

      for (const relation of relations) {
        const inputFieldName = relation.propertyName;
        const storedFieldName =
          getMongoStoredRelationField(relation) || inputFieldName;
        const fieldName =
          inputFieldName in result ? inputFieldName : storedFieldName;

        if (!(fieldName in result)) {
          continue;
        }

        const isInverse =
          relation.type === 'one-to-many' ||
          (relation.type === 'one-to-one' &&
            (relation.mappedBy || relation.isInverse));
        if (
          isInverse ||
          relation.type === 'many-to-many' ||
          relation.type === 'one-to-one' ||
          (relation as any).isUnique
        ) {
          return null;
        }

        const fieldValue = result[fieldName];
        if (fieldValue === null || fieldValue === undefined) {
          result[storedFieldName] = null;
          if (storedFieldName !== fieldName) delete result[fieldName];
          continue;
        }

        let objectId: ObjectId | null = null;
        if (fieldValue instanceof ObjectId) {
          objectId = fieldValue;
        } else if (
          typeof fieldValue === 'string' &&
          ObjectId.isValid(fieldValue)
        ) {
          objectId = new ObjectId(fieldValue);
        } else if (
          typeof fieldValue === 'object' &&
          !Array.isArray(fieldValue) &&
          !(fieldValue instanceof Date)
        ) {
          if (!Object.keys(fieldValue).every((key) => key === '_id' || key === 'id')) {
            return null;
          }
          const rawId = fieldValue._id ?? fieldValue.id;
          if (rawId instanceof ObjectId) {
            objectId = rawId;
          } else if (typeof rawId === 'string' && ObjectId.isValid(rawId)) {
            objectId = new ObjectId(rawId);
          }
        }

        if (!objectId) {
          return null;
        }

        result[storedFieldName] = objectId;
        if (storedFieldName !== fieldName) delete result[fieldName];

        const targetCollection =
          relation.targetTableName || relation.targetTable;
        if (!targetCollection) {
          return null;
        }
        let targetRefs = referencesByTarget.get(targetCollection);
        if (!targetRefs) {
          targetRefs = new Map<string, ObjectId>();
          referencesByTarget.set(targetCollection, targetRefs);
        }
        targetRefs.set(objectId.toHexString(), objectId);
      }

      if (validFields) {
        for (const key of Object.keys(result)) {
          if (!validFields.has(key)) {
            delete result[key];
          }
        }
      }

      const {
        id: _id,
        createdAt: _ca,
        updatedAt: _ua,
        ...cleanRecord
      } = result;
      const dataWithTimestamps = {
        ...cleanRecord,
        createdAt: now,
        updatedAt: now,
      };
      context.relationData = dataWithTimestamps;
      if (fieldPermission) {
        await fieldPermission.check(collectionName, 'create', dataWithTimestamps);
      }
      const dataEncrypted = await this.encryptEncryptedFields(
        collectionName,
        dataWithTimestamps,
      );
      rowContexts.push(context);
      processedRows.push({
        ...dataEncrypted,
        _id:
          dataEncrypted._id instanceof ObjectId
            ? dataEncrypted._id
            : new ObjectId(),
      });
    }

    for (const [targetCollection, refs] of referencesByTarget.entries()) {
      const ids = Array.from(refs.values());
      if (ids.length === 0) continue;
      const existing = await this.collection(targetCollection)
        .find({ _id: { $in: ids } } as any, { projection: { _id: 1 } })
        .toArray();
      const existingIds = new Set(
        existing.map((doc: any) => doc._id?.toString()).filter(Boolean),
      );
      if (ids.some((id) => !existingIds.has(id.toHexString()))) {
        return null;
      }
    }

    return { processedRows, rowContexts };
  }

  traceSaga(event: string, payload: Record<string, unknown>): void {
    if (!this.sagaTraceFile) return;
    appendFileSync(
      this.sagaTraceFile,
      `${JSON.stringify({ event, ts: Date.now(), ...payload })}\n`,
    );
  }

  async find(options: {
    tableName: string;
    filter?: any;
    limit?: number;
    skip?: number;
  }): Promise<any[]> {
    const { tableName, filter = {}, limit, skip } = options;
    const collection = this.collection(tableName);
    const context: MongoHookContext = {
      collectionName: tableName,
      operation: 'select',
      originalFilter: filter,
    };
    const processedFilter = await this.mongoHookManagerService.runHooks(
      'beforeSelect',
      tableName,
      filter,
      context,
    );

    let cursor = collection.find(processedFilter, this.ioSignal());

    if (skip) cursor = cursor.skip(skip);
    if (limit) cursor = cursor.limit(limit);

    const results = await cursor.toArray();
    return this.mongoHookManagerService.runHooks(
      'afterSelect',
      tableName,
      results,
      context,
    );
  }

  async findOne(collectionName: string, filter: any): Promise<any> {
    const collection = this.collection(collectionName);
    const context: MongoHookContext = {
      collectionName,
      operation: 'findOne',
      originalFilter: filter,
    };
    const processedFilter = await this.mongoHookManagerService.runHooks(
      'beforeSelect',
      collectionName,
      filter,
      context,
    );
    const result = await collection.findOne(processedFilter, this.ioSignal());
    return this.mongoHookManagerService.runHooks(
      'afterSelect',
      collectionName,
      result,
      context,
    );
  }

  async parseResult(result: any, tableName: string): Promise<any> {
    if (!result || !tableName) return result;
    const afterSelectHooks = this.mongoHookManagerService.getHooks().afterSelect;
    if (
      afterSelectHooks.length === 1 &&
      afterSelectHooks[0] === this.defaultAfterSelectHook
    ) {
      const metadata =
        this.runtimeRegistryService.lookupTableByName(tableName);
      if (!metadata?.columns) return result;
      return decryptResultFields(result, metadata.columns);
    }
    const context: MongoHookContext = {
      collectionName: tableName,
      operation: 'select',
    };
    return this.mongoHookManagerService.runHooks(
      'afterSelect',
      tableName,
      result,
      context,
    );
  }

  async processNestedRelations(tableName: string, data: any): Promise<any> {
    return this.mongoRelationManagerService.processNestedRelations(
      tableName,
      data,
      (name) => this.collection(name),
      this.checkPolicy.bind(this),
      this.insertOne.bind(this),
      this.updateOne.bind(this),
    );
  }

  async stripNonUpdatableFields(
    collectionName: string,
    data: any,
  ): Promise<any> {
    const tableMetadata =
      this.runtimeRegistryService.getTableMetadata(collectionName);
    if (!tableMetadata || !tableMetadata.columns) return data;

    const filteredData = { ...data };

    for (const column of tableMetadata.columns) {
      if (column.isUpdatable === false && column.name in filteredData) {
        if (isGeneratedScriptPersistenceField(collectionName, column.name)) {
          continue;
        }
        delete filteredData[column.name];
      }
    }

    return filteredData;
  }

  private async encryptEncryptedFields(
    collectionName: string,
    data: any,
  ): Promise<any> {
    const tableMetadata =
      this.runtimeRegistryService.lookupTableByName(collectionName);
    if (!tableMetadata?.columns) return data;
    return encryptRecordFields(data, tableMetadata.columns);
  }

  async stripUnknownColumns(collectionName: string, data: any): Promise<any> {
    const tableMetadata =
      this.runtimeRegistryService.lookupTableByName(collectionName);
    if (!tableMetadata) return data;

    const validFields = buildMongoWritableFieldSet(tableMetadata);
    const temporalFields = new Map<string, string>(
      (tableMetadata.columns || [])
        .filter((col: any) => isTemporalColumnType(col?.type))
        .map((col: any) => [col.name, col.type]),
    );

    const stripped = { ...data };
    for (const key of Object.keys(stripped)) {
      if (!validFields.has(key)) {
        delete stripped[key];
        continue;
      }
      if (temporalFields.has(key)) {
        stripped[key] = coerceTemporalContractValue(stripped[key], temporalFields.get(key)!);
      }
    }
    return stripped;
  }

  applyUpdateTimestamp(data: any): any {
    const {
      _id,
      id: _idField,
      createdAt: _ca,
      updatedAt: _ua,
      ...cleanData
    } = data;
    return {
      ...cleanData,
      updatedAt: new Date(),
    };
  }

  async updateOne(
    collectionName: string,
    id: string,
    data: any,
    options?: { returning?: boolean },
  ): Promise<any> {
    const collection = this.collection(collectionName);
    const objectId = new ObjectId(id);
    const context: MongoHookContext = {
      collectionName,
      operation: 'update',
      originalData: data,
      recordId: objectId,
    };
    const processedData = await this.mongoHookManagerService.runHooks(
      'beforeUpdate',
      collectionName,
      data,
      context,
    );

    if (options?.returning === false) {
      const updateResult = await collection.updateOne(
        { _id: objectId },
        { $set: processedData },
        this.ioSignal(),
      );
      context.updateResult = updateResult;
      await this.mongoHookManagerService.runHooks(
        'afterUpdate',
        collectionName,
        updateResult,
        context,
      );
      return undefined;
    }

    const hooks = this.mongoHookManagerService.getHooks();
    if (
      !this.appTxSessionAls.getStore() &&
      hooks.afterUpdate.length <= 1 &&
      hooks.beforeSelect.length === 0 &&
      typeof collection.findOneAndUpdate === 'function'
    ) {
      const updatedDoc = await collection.findOneAndUpdate(
        { _id: objectId },
        { $set: processedData },
        { ...this.ioSignal(), returnDocument: 'after' },
      );
      const updateResult = updatedDoc
        ? {
            acknowledged: true,
            matchedCount: 1,
            modifiedCount: 1,
            upsertedCount: 0,
            upsertedId: null,
          }
        : {
            acknowledged: true,
            matchedCount: 0,
            modifiedCount: 0,
            upsertedCount: 0,
            upsertedId: null,
          };
      context.updateResult = updateResult;
      await this.mongoHookManagerService.runHooks(
        'afterUpdate',
        collectionName,
        updateResult,
        context,
      );
      if (!updatedDoc) return null;
      return this.mongoHookManagerService.runHooks(
        'afterSelect',
        collectionName,
        updatedDoc,
        {
          collectionName,
          operation: 'findOne',
          originalFilter: { _id: objectId },
        },
      );
    }

    const updateResult = await collection.updateOne(
      { _id: objectId },
      { $set: processedData },
      this.ioSignal(),
    );
    context.updateResult = updateResult;

    await this.mongoHookManagerService.runHooks(
      'afterUpdate',
      collectionName,
      updateResult,
      context,
    );

    return this.findOne(collectionName, { _id: objectId });
  }

  async deleteOne(collectionName: string, id: string): Promise<boolean> {
    const collection = this.collection(collectionName);
    const objectId = new ObjectId(id);
    const filter = { _id: objectId };
    const context: MongoHookContext = {
      collectionName,
      operation: 'delete',
      originalFilter: filter,
      recordId: objectId,
    };
    const processedFilter = await this.mongoHookManagerService.runHooks(
      'beforeDelete',
      collectionName,
      filter,
      context,
    );
    if (!context.deletedRecord) {
      return false;
    }

    const result = await collection.deleteOne(processedFilter, this.ioSignal());
    context.deleteResult = result;
    const hookResult = await this.mongoHookManagerService.runHooks(
      'afterDelete',
      collectionName,
      result,
      context,
    );
    return hookResult.deletedCount > 0;
  }

  async count(collectionName: string, filter: any = {}): Promise<number> {
    const collection = this.collection(collectionName);
    const context: MongoHookContext = {
      collectionName,
      operation: 'count',
      originalFilter: filter,
    };
    const processedFilter = await this.mongoHookManagerService.runHooks(
      'beforeSelect',
      collectionName,
      filter,
      context,
    );
    const count = await collection.countDocuments(
      processedFilter,
      this.ioSignal(),
    );
    return this.mongoHookManagerService.runHooks(
      'afterSelect',
      collectionName,
      count,
      context,
    );
  }

  private extractDbName(uri: string): string {
    const match = uri.match(/\/([^/?]+)(\?|$)/);
    return match?.[1] ?? 'enfyra';
  }
}

export class NativeSessionCollection<T extends Document = Document> {
  constructor(
    private readonly base: Collection<T>,
    private readonly session: ClientSession,
  ) {}

  find(filter: any, options?: any): any {
    let cursor = this.base.find(filter as any, {
      ...options,
      session: this.session,
    });
    let skipVal = 0;
    let limitVal: number | undefined;
    const self = {
      sort: (sort: any) => {
        cursor = cursor.sort(sort);
        return self;
      },
      project: (projection: any) => {
        cursor = cursor.project(projection);
        return self;
      },
      skip: (n: number) => {
        skipVal = n;
        return self;
      },
      limit: (n: number) => {
        limitVal = n;
        return self;
      },
      toArray: () => {
        let c = cursor;
        if (skipVal) {
          c = c.skip(skipVal);
        }
        if (limitVal !== undefined) {
          c = c.limit(limitVal);
        }
        return c.toArray();
      },
      then: (onFulfilled: any, onRejected: any) =>
        self.toArray().then(onFulfilled, onRejected),
      async *[Symbol.asyncIterator]() {
        for (const document of await self.toArray()) yield document;
      },
    };
    return self;
  }

  findOne(filter: any, options?: any) {
    return this.base.findOne(filter, { ...options, session: this.session });
  }

  countDocuments(filter?: any, options?: any) {
    return this.base.countDocuments(filter || {}, {
      ...options,
      session: this.session,
    });
  }

  insertOne(doc: any, options?: any) {
    return this.base.insertOne(doc, { ...options, session: this.session });
  }

  insertMany(docs: any[], options?: any) {
    return this.base.insertMany(docs, { ...options, session: this.session });
  }

  updateOne(filter: any, update: any, options?: any) {
    return this.base.updateOne(filter, update, {
      ...options,
      session: this.session,
    });
  }

  updateMany(filter: any, update: any, options?: any) {
    return this.base.updateMany(filter, update, {
      ...options,
      session: this.session,
    });
  }

  deleteOne(filter?: any, options?: any) {
    return this.base.deleteOne(filter, { ...options, session: this.session });
  }

  deleteMany(filter?: any, options?: any) {
    return this.base.deleteMany(filter || {}, {
      ...options,
      session: this.session,
    });
  }

  aggregate(pipeline: any[], options?: any) {
    return this.base.aggregate(pipeline, {
      ...options,
      session: this.session,
    });
  }

  bulkWrite(operations: any[], options?: any) {
    return this.base.bulkWrite(operations, {
      ...options,
      session: this.session,
    });
  }

  replaceOne(filter: any, replacement: any, options?: any) {
    return this.base.replaceOne(filter, replacement, {
      ...options,
      session: this.session,
    });
  }

  findOneAndUpdate(filter: any, update: any, options?: any) {
    return this.base.findOneAndUpdate(filter, update, {
      ...options,
      session: this.session,
    });
  }

  distinct(field: string, filter?: any, options?: any) {
    return this.base.distinct(field, filter || {}, {
      ...options,
      session: this.session,
    });
  }

  estimatedDocumentCount(options?: any) {
    return this.base.estimatedDocumentCount(options);
  }

  listIndexes(options?: any) {
    return this.base.listIndexes({ ...options, session: this.session });
  }

  indexes(options?: any) {
    return this.base.indexes({ ...options, session: this.session });
  }

  createIndex(keys: any, options?: any) {
    return this.base.createIndex(keys, {
      ...options,
      session: this.session,
    });
  }

  dropIndex(name: string, options?: any) {
    return this.base.dropIndex(name, {
      ...options,
      session: this.session,
    });
  }

  rename(name: string, options?: any) {
    return this.base.rename(name, {
      ...options,
      session: this.session,
    });
  }

  drop(options?: any) {
    return this.base.drop({ ...options, session: this.session });
  }
}

export class SagaCollection<_T extends Document = Document> {
  constructor(
    private readonly name: string,
    private readonly mongo: MongoService,
  ) {}

  private session(): MongoSagaSession {
    const tx = this.mongo.getActiveSagaSession();
    if (!tx) {
      throw new Error('No active saga session');
    }
    return tx;
  }

  find(filter?: any, options?: any): any {
    const collName = this.name;
    const getTx = () => this.session();
    let skipVal = 0;
    let limitVal: number | undefined;
    let sortVal: any;
    let projectionVal: any = options?.projection;
    const self = {
      sort: (sort: any) => {
        sortVal = sort;
        return self;
      },
      project: (projection: any) => {
        projectionVal = projection;
        return self;
      },
      skip: (n: number) => {
        skipVal = n;
        return self;
      },
      limit: (n: number) => {
        limitVal = n;
        return self;
      },
      toArray: () =>
        getTx().find(collName, filter, {
          ...(skipVal ? { skip: skipVal } : {}),
          ...(limitVal === undefined ? {} : { limit: limitVal }),
          sort: sortVal,
          projection: projectionVal,
        }),
      then: (onFulfilled: any, onRejected: any) =>
        self.toArray().then(onFulfilled, onRejected),
      async *[Symbol.asyncIterator]() {
        for (const document of await self.toArray()) yield document;
      },
    };
    return self;
  }

  findOne(filter: any, options?: any) {
    return this.session().findOne(this.name, filter, options);
  }

  countDocuments(filter?: any) {
    return this.session().countDocuments(this.name, filter || {});
  }

  estimatedDocumentCount(options?: any) {
    return this.mongo
      .getRawDb()
      .collection(this.name)
      .estimatedDocumentCount(options);
  }

  async insertOne(doc: any, options?: any) {
    const r = await this.session().insertOne(this.name, doc, options);
    return { acknowledged: true, insertedId: r._id };
  }

  insertMany(docs: any[], options?: any) {
    return this.session().insertMany(this.name, docs, options);
  }

  async updateOne(filter: any, update: any, options?: any) {
    return this.session().updateOneByFilter(this.name, filter, update, options);
  }

  updateMany(filter: any, update: any, options?: any) {
    return this.session().updateManyByFilter(
      this.name,
      filter,
      update,
      options,
    );
  }

  async deleteOne(filter?: any, options?: any) {
    const tx = this.session();
    if (filter && filter._id != null) {
      const ok = await tx.deleteOne(this.name, filter._id, options);
      return { deletedCount: ok ? 1 : 0, acknowledged: true };
    }
    const doc = await tx.findOne(this.name, filter || {});
    if (!doc) {
      return { deletedCount: 0, acknowledged: true };
    }
    const ok = await tx.deleteOne(this.name, doc._id, options);
    return { deletedCount: ok ? 1 : 0, acknowledged: true };
  }

  async deleteMany(filter?: any, options?: any) {
    const tx = this.session();
    const coll = this.mongo.getRawDb().collection(this.name);
    const cursor = coll.find(filter || {}, {
      ...this.mongo.ioSignalPublic(),
      projection: { _id: 1 },
    });
    const batch: ObjectId[] = [];
    const BATCH = 500;
    let total = 0;
    const flush = async () => {
      if (batch.length === 0) return;
      const r = await tx.deleteMany(this.name, batch, options);
      total += r.deletedCount ?? 0;
      batch.length = 0;
    };
    for await (const doc of cursor) {
      batch.push(doc._id);
      if (batch.length >= BATCH) {
        await flush();
      }
    }
    await flush();
    return { deletedCount: total, acknowledged: true };
  }

  aggregate(pipeline: any[], options?: any) {
    return this.session().aggregate(this.name, pipeline, options);
  }

  bulkWrite(operations: any[], options?: any) {
    return this.executeBulkWrite(operations, options);
  }

  replaceOne(filter: any, replacement: any, options?: any) {
    return this.session().replaceOneByFilter(
      this.name,
      filter,
      replacement,
      options,
    );
  }

  async findOneAndUpdate(filter: any, update: any, options?: any) {
    const before = await this.findOne(filter);
    await this.updateOne(filter, update, options);
    if (options?.returnDocument === 'before') return before;
    // Re-read by _id: the update may have changed a field the caller filtered on,
    // in which case re-querying by that filter returns null for a successful update.
    if (before?._id != null) return this.findOne({ _id: before._id });
    return this.findOne(filter);
  }

  distinct(field: string, filter?: any) {
    return this.mongo
      .getRawDb()
      .collection(this.name)
      .distinct(field, filter || {});
  }

  listIndexes(options?: any) {
    return this.mongo.getRawDb().collection(this.name).listIndexes(options);
  }

  indexes(options?: any) {
    return this.mongo.getRawDb().collection(this.name).indexes(options);
  }

  createIndex(keys: any, options?: any) {
    return this.session().createIndex(this.name, keys, options);
  }

  dropIndex(name: string) {
    return this.session().dropIndex(this.name, name);
  }

  rename(name: string) {
    return this.session().renameCollection(this.name, name);
  }

  drop() {
    return this.session().dropCollection(this.name);
  }

  private async executeBulkWrite(operations: any[], options?: any) {
    this.session().assertWithinMaxDuration();
    let insertedCount = 0;
    let matchedCount = 0;
    let modifiedCount = 0;
    let deletedCount = 0;
    for (const operation of operations) {
      if (operation.insertOne) {
        await this.insertOne(operation.insertOne.document, options);
        insertedCount++;
        continue;
      }
      if (operation.updateOne) {
        const result = await this.updateOne(
          operation.updateOne.filter,
          operation.updateOne.update,
          operation.updateOne,
        );
        matchedCount += result.matchedCount ?? 0;
        modifiedCount += result.modifiedCount ?? 0;
        continue;
      }
      if (operation.replaceOne) {
        const result = await this.replaceOne(
          operation.replaceOne.filter,
          operation.replaceOne.replacement,
          operation.replaceOne,
        );
        matchedCount += result.matchedCount ?? 0;
        modifiedCount += result.modifiedCount ?? 0;
        continue;
      }
      if (operation.deleteOne) {
        const result = await this.deleteOne(
          operation.deleteOne.filter,
          operation.deleteOne,
        );
        deletedCount += result.deletedCount ?? 0;
        continue;
      }
      throw new Error('Unsupported saga bulkWrite operation');
    }
    return {
      acknowledged: true,
      insertedCount,
      matchedCount,
      modifiedCount,
      deletedCount,
      upsertedCount: 0,
      upsertedIds: {},
      insertedIds: {},
    };
  }
}
