import { Logger } from '../../shared/logger';
import type { Knex } from 'knex';
import { AsyncLocalStorage } from 'async_hooks';
import { v7 as uuidv7 } from 'uuid';
import { getIoAbortSignal } from '@enfyra/kernel';
import { BadRequestException } from '../../domain/exceptions';
import type { Cradle } from '../../container';
import {
  ExtendedKnex,
  type KnexQueryOptions,
} from './types/knex-extended.types';
import { KnexEntityManager } from './entity-manager';
import { FieldStripper } from './utils/field-stripper';
import { serializeTransactionClient } from './utils/transaction-serializer.util';
import { parseDatabaseUri } from './utils/uri-parser';
import { CACHE_EVENTS } from '../../shared/utils/cache-events.constants';
import { registerPgDateTypeParser } from '../../shared/utils/temporal-write.util';
import { DatabaseConfigService, EnvService } from '../../shared/services';
import { ReplicationManager } from './services/replication-manager.service';
import { KnexHookManagerService } from './services/knex-hook-manager.service';
import { LifecycleAware } from '../../shared/interfaces/lifecycle-aware.interface';
import { SQL_ACQUIRE_TIMEOUT_MS } from '../../shared/utils/auto-scaling.constants';
import { resolveSqlPoolConfig } from './utils/sql-pool-config.util';
import {
  MYSQL_DRIVER_TIMEZONE,
  applyMySqlSessionTimeZone,
  parseMySqlUtcTemporal,
} from './utils/sql-temporal-contract.util';

type TableParseDescriptor = {
  simpleJsonFields: readonly string[];
  relationTargets: ReadonlyMap<string, string>;
  hasDefinitionTables: boolean;
};

type MetadataParseCache = {
  byTable: Map<string, TableParseDescriptor | null>;
  hasDefinitionTables: boolean;
};

export class KnexService implements LifecycleAware {
  private knexInstance!: Knex;
  private readonly logger = new Logger(KnexService.name);
  private columnTypesMap: Map<string, Map<string, string>> = new Map();
  private readonly parseDescriptorCache = new WeakMap<
    object,
    MetadataParseCache
  >();
  private dbType!: string;
  private readonly knexContext = new AsyncLocalStorage<
    Knex | Knex.Transaction
  >();
  private readonly cascadeContext = new AsyncLocalStorage<Map<string, any>>();
  private readonly policyServiceContext = new AsyncLocalStorage<{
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

  private fieldStripper!: FieldStripper;
  private hookManager!: KnexHookManagerService;

  private readonly databaseConfigService: DatabaseConfigService;
  private readonly envService: EnvService;
  private readonly knexHookManagerService: KnexHookManagerService;
  private readonly replicationManager: ReplicationManager | undefined;
  private readonly lazyRef: Cradle;

  constructor(deps: {
    databaseConfigService: DatabaseConfigService;
    knexHookManagerService: KnexHookManagerService;
    replicationManager?: ReplicationManager;
    lazyRef: Cradle;
    envService: EnvService;
  }) {
    this.databaseConfigService = deps.databaseConfigService;
    this.knexHookManagerService = deps.knexHookManagerService;
    this.replicationManager = deps.replicationManager;
    this.lazyRef = deps.lazyRef;
    this.envService = deps.envService;
  }

  async init(): Promise<void> {
    const start = Date.now();
    const DB_TYPE = this.databaseConfigService.getDbType();
    this.dbType = DB_TYPE;

    if (this.databaseConfigService.isMongoDb()) {
      return;
    }

    if (this.replicationManager) {
      let retries = 50;
      while (retries > 0) {
        try {
          const masterKnex = this.replicationManager.getMasterKnex();
          if (masterKnex) {
            this.knexInstance = masterKnex;
            break;
          }
        } catch (error) {}
        await new Promise((resolve) => setTimeout(resolve, 100));
        retries--;
      }

      if (!this.knexInstance) {
        this.logger.warn(
          'ReplicationManager not ready after waiting, falling back to direct connection',
        );
      }
    }

    if (!this.knexInstance) {
      const DB_URI = this.envService.get('DB_URI');
      let connectionConfig: {
        host: string;
        port: number;
        user: string;
        password: string;
        database: string;
        filename?: string;
      };

      if (DB_URI) {
        const parsed = parseDatabaseUri(DB_URI);
        connectionConfig = {
          host: parsed.host,
          port: parsed.port,
          user: parsed.user,
          password: parsed.password,
          database: parsed.database,
          ...(parsed.filename === undefined
            ? {}
            : { filename: parsed.filename }),
        };
      } else {
        connectionConfig = {
          host: 'localhost',
          port: this.databaseConfigService.isPostgres() ? 5432 : 3306,
          user: 'root',
          password: '',
          database: 'enfyra',
        };
      }

      const poolConfig = resolveSqlPoolConfig(DB_TYPE, this.envService);
      // The pg driver returns a `date` column as local midnight, which serializes
      // to the wrong calendar day on a host that is not on UTC. The mysql2 side
      // already reads DATE as a string through `typeCast`; this is the pg side.
      if (this.databaseConfigService.isPostgres()) {
        registerPgDateTypeParser();
      }
      const isPostgres = this.databaseConfigService.isPostgres();
      const knexMod = await import('knex');
      const knex = knexMod.knex ?? knexMod.default;
      this.knexInstance = knex({
        client: isPostgres ? 'pg' : 'mysql2',
        connection: {
          host: connectionConfig.host,
          port: connectionConfig.port,
          user: connectionConfig.user,
          password: connectionConfig.password,
          database: connectionConfig.database,
          ...(isPostgres ? {} : { timezone: MYSQL_DRIVER_TIMEZONE }),
          typeCast: (field: any, next: any) => {
            // With the session and driver pinned to UTC, MySQL hands back a UTC wall
            // clock with no offset in the text. Reading it as a Date here keeps the
            // value on the instant it stores, matching what PostgreSQL returns for
            // `TIMESTAMPTZ`; a plain string would be re-parsed in the host zone by
            // every caller that builds a Date from it.
            if (field.type === 'DATETIME' || field.type === 'TIMESTAMP') {
              return parseMySqlUtcTemporal(field.string());
            }
            // A residual `DATE` column carries a calendar day rather than an instant,
            // so it stays the plain date string.
            if (field.type === 'DATE') {
              return field.string();
            }
            if (field.type === 'LONGLONG') {
              return field.string();
            }
            if (field.type === 'TINY' && field.length === 1) {
              const val = field.string();
              return val === null ? null : val === '1';
            }
            return next();
          },
        },
        useNullAsDefault: false,
        pool: {
          min: poolConfig.min,
          max: poolConfig.max,
          ...(isPostgres
            ? {}
            : {
                afterCreate: (
                  connection: any,
                  done: (error: unknown, connection?: any) => void,
                ) => applyMySqlSessionTimeZone(connection, done),
              }),
        },
        acquireConnectionTimeout: SQL_ACQUIRE_TIMEOUT_MS,
        debug: false,
      });
    }

    this.fieldStripper = new FieldStripper(
      this.lazyRef.runtimeRegistryService || (null as any),
    );
    this.hookManager = this.knexHookManagerService;

    this.hookManager.initialize(
      this.dbType,
      this.knexInstance,
      this.knexContext,
      this.cascadeContext,
      this.policyServiceContext,
      this.fieldPermissionContext,
      () => this.getActiveKnex(),
      (tableName, data) => this.stripUnknownColumns(tableName, data),
      (tableName, data) => this.stripNonUpdatableFields(tableName, data),
      (tableName, data, trx) => this.insertWithCascade(tableName, data, trx),
      (tableName, recordId, data, trx) =>
        this.updateWithCascade(tableName, recordId, data, trx),
      (tableName, rows, trx) =>
        this.insertManyWithCascade(tableName, rows, trx),
    );

    try {
      await this.knexInstance.raw('SELECT 1');
      this.logger.log(`Connected in ${Date.now() - start}ms`);
    } catch (error) {
      this.logger.error('Failed to establish Knex connection:', error);
      throw error;
    }

    this.lazyRef?.eventEmitter?.on?.(
      CACHE_EVENTS.METADATA_LOADED,
      this.onMetadataLoaded,
    );
  }

  private readonly onMetadataLoaded = () => this.invalidateMetadataCaches();

  invalidateMetadataCaches(): void {
    this.columnTypesMap.clear();
    this.relationTargetMap.clear();
    KnexEntityManager.clearIdColumnCache();
  }

  async onDestroy(): Promise<void> {
    this.lazyRef?.eventEmitter?.off?.(
      CACHE_EVENTS.METADATA_LOADED,
      this.onMetadataLoaded,
    );
    if (this.coordinatesPoolViaReplication()) {
      return;
    }
    this.logger.log('Destroying Knex connection...');
    if (this.knexInstance) {
      await this.knexInstance.destroy();
      this.logger.log('Knex connection destroyed');
    }
  }

  private getActiveKnex(): Knex | Knex.Transaction {
    return this.knexContext.getStore() || this.knexInstance;
  }

  private getActiveCascadeMap(): Map<string, any> {
    return this.cascadeContext.getStore() || new Map();
  }

  private async isJunctionTable(tableName: string): Promise<boolean> {
    const metadata = this.lazyRef.runtimeRegistryService?.getMetadata();
    if (!metadata) return false;

    const tables =
      Array.from(metadata.tables?.values?.() || []) ||
      metadata.tablesList ||
      [];
    for (const table of tables) {
      if (!table.relations) continue;
      for (const rel of table.relations) {
        if (
          rel.type === 'many-to-many' &&
          rel.junctionTableName === tableName
        ) {
          return true;
        }
      }
    }
    return false;
  }

  private async getBooleanFieldsForTable(
    tableName: string,
  ): Promise<Set<string>> {
    const booleanFields = new Set<string>();

    const tableMetadata =
      this.lazyRef.runtimeRegistryService.lookupTableByName(tableName);
    if (!tableMetadata) return booleanFields;

    if (tableMetadata.columns) {
      for (const column of tableMetadata.columns) {
        if (column.type === 'boolean') {
          booleanFields.add(column.name);
        }
      }
    }

    return booleanFields;
  }

  private async runHooks(
    event:
      | 'beforeInsert'
      | 'afterInsert'
      | 'beforeUpdate'
      | 'afterUpdate'
      | 'beforeDelete'
      | 'afterDelete'
      | 'beforeSelect'
      | 'afterSelect',
    ...args: any[]
  ): Promise<any> {
    return this.hookManager.runHooks(event, ...args);
  }

  private wrapQueryBuilder(
    qb: any,
    currentKnex?: Knex,
    options?: KnexQueryOptions,
  ): any {
    return this.hookManager.wrapQueryBuilder(
      qb,
      currentKnex ?? this.knexInstance,
      () => this.getKnexForWrite(),
      this.knexContext,
      this.cascadeContext,
      options,
      (context, run) => this.runWithRuntimeWriteLease(run, context),
    );
  }

  private async stripUnknownColumns(
    tableName: string,
    data: any,
  ): Promise<any> {
    return this.fieldStripper.stripUnknownColumns(tableName, data);
  }

  private async stripNonUpdatableFields(
    tableName: string,
    data: any,
  ): Promise<any> {
    return this.fieldStripper.stripNonUpdatableFields(tableName, data);
  }

  coordinatesPoolViaReplication(): boolean {
    return (
      !!this.replicationManager &&
      !!this.knexInstance &&
      this.knexInstance === this.replicationManager.getMasterKnex()
    );
  }

  applyCoordinatedPoolMax(poolMax: number): void {
    if (!this.knexInstance || this.dbType === 'mongodb') {
      return;
    }
    if (this.coordinatesPoolViaReplication()) {
      this.logger.warn(
        'applyCoordinatedPoolMax called but replication is active; use ReplicationManager.applyCoordinatedTotalPoolMax instead',
      );
      return;
    }
    const pool = this.knexInstance.client.pool;
    const used = typeof pool?.numUsed === 'function' ? pool.numUsed() : '?';
    const idle = typeof pool?.numFree === 'function' ? pool.numFree() : '?';
    const pending =
      typeof pool?.numPendingAcquires === 'function'
        ? pool.numPendingAcquires()
        : '?';
    const max = typeof pool?.max === 'number' ? pool.max : '?';
    const available =
      typeof max === 'number' &&
      typeof used === 'number' &&
      typeof pending === 'number'
        ? Math.max(0, max - used - pending)
        : '?';
    this.logger.debug(
      `Pool before resize: used=${used} available=${available} idle=${idle} pending=${pending} max=${max}`,
    );
    const p = pool as { min?: number; max: number };
    const nextMax = Math.max(1, Math.trunc(poolMax));
    const poolConfig = resolveSqlPoolConfig(this.dbType, this.envService);
    const nextMin = Math.max(0, Math.min(poolConfig.min, nextMax));
    p.min = nextMin;
    p.max = nextMax;
    this.logger.log(`SQL pool coordinated: max=${nextMax} min=${nextMin}`);
  }

  getPoolStats() {
    const pool = this.knexInstance?.client?.pool;
    if (!pool) return null;
    const used = typeof pool.numUsed === 'function' ? pool.numUsed() : 0;
    const idle = typeof pool.numFree === 'function' ? pool.numFree() : 0;
    const pending =
      typeof pool.numPendingAcquires === 'function'
        ? pool.numPendingAcquires()
        : 0;
    const max = typeof pool.max === 'number' ? pool.max : null;
    const available = max == null ? idle : Math.max(0, max - used - pending);
    return {
      used,
      idle,
      available,
      pending,
      min: typeof pool.min === 'number' ? pool.min : null,
      max,
    };
  }

  getKnex(options: KnexQueryOptions = {}): ExtendedKnex {
    if (!this.knexInstance) {
      throw new Error('Knex instance not initialized. Call init first.');
    }

    const baseKnex = this.knexContext.getStore() || this.knexInstance;
    const getKnexForRead = () => this.getKnexForRead();
    const getKnexForWrite = () => this.getKnexForWrite();
    const runWithWriteLease = <T>(run: () => Promise<T>, context: string) =>
      this.runWithRuntimeWriteLease(run, context);
    const wrapQueryBuilder = (qb: any, knexInstance: any) =>
      this.wrapQueryBuilder(qb, knexInstance, options);

    return new Proxy(baseKnex, {
      get(target, prop) {
        const value = (target as any)[prop];

        if (typeof value === 'function') {
          if (prop === 'table' || prop === 'from' || prop === 'queryBuilder') {
            return function (...args: any[]) {
              const knexInstance = getKnexForRead();
              const qb = value.apply(knexInstance, args);
              return wrapQueryBuilder(qb, knexInstance);
            };
          }

          if (prop === 'raw') {
            return function (sql: string, ...rawArgs: any[]) {
              const sqlUpper = sql.trim().toUpperCase();
              const isReadQuery =
                sqlUpper.startsWith('SELECT') ||
                sqlUpper.startsWith('SHOW') ||
                sqlUpper.startsWith('DESCRIBE') ||
                sqlUpper.startsWith('EXPLAIN');

              const knexInstance = isReadQuery
                ? getKnexForRead()
                : getKnexForWrite();
              const raw = value.apply(knexInstance, [sql, ...rawArgs]);
              if (isReadQuery) {
                return raw;
              }
              return new Proxy(raw, {
                get(rawTarget, rawProp) {
                  if (rawProp === 'then') {
                    return (onFulfilled: any, onRejected: any) =>
                      runWithWriteLease(
                        async () => await rawTarget,
                        'raw-sql-write',
                      ).then(onFulfilled, onRejected);
                  }
                  const rawValue = Reflect.get(rawTarget, rawProp, rawTarget);
                  return typeof rawValue === 'function'
                    ? rawValue.bind(rawTarget)
                    : rawValue;
                },
              });
            };
          }

          return value.bind(target);
        }

        return value;
      },
      apply(target, thisArg, args: [string]) {
        const knexInstance = getKnexForRead();
        const qb = Reflect.apply(target, knexInstance, args);
        return wrapQueryBuilder(qb, knexInstance);
      },
    }) as ExtendedKnex;
  }

  private getKnexForRead(): Knex | Knex.Transaction {
    const activeTransaction = this.knexContext.getStore();
    if (activeTransaction) return activeTransaction;
    if (this.replicationManager) {
      return this.replicationManager.getReplicaKnex();
    }
    return this.knexInstance;
  }

  private getKnexForWrite(): Knex | Knex.Transaction {
    const activeTransaction = this.knexContext.getStore();
    if (activeTransaction) return activeTransaction;
    if (this.replicationManager) {
      return this.replicationManager.getMasterKnex();
    }
    return this.knexInstance;
  }

  async raw(sql: string, bindings?: any[]): Promise<any> {
    return await this.getActiveKnex().raw(sql, bindings ?? []);
  }

  async hasTable(tableName: string): Promise<boolean> {
    return await this.knexInstance.schema.hasTable(tableName);
  }

  async hasColumn(tableName: string, columnName: string): Promise<boolean> {
    return await this.knexInstance.schema.hasColumn(tableName, columnName);
  }

  async getTableNames(): Promise<string[]> {
    if (this.databaseConfigService.isPostgres()) {
      const result = await this.knexInstance.raw(`
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = current_schema()
      `);
      return result.rows.map((row: any) => row.tablename);
    } else {
      const result = await this.knexInstance.raw(`
        SELECT TABLE_NAME
        FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE()
      `);
      return result[0].map((row: any) => row.TABLE_NAME);
    }
  }

  async insertWithAutoUUID(tableName: string, data: any | any[]): Promise<any> {
    const records = Array.isArray(data) ? data : [data];
    const tableColumns = this.columnTypesMap.get(tableName);
    const now = this.knexInstance.fn.now();

    if (tableColumns) {
      for (const record of records) {
        for (const [colName, colType] of tableColumns.entries()) {
          if (
            colType === 'uuid' &&
            (record[colName] === null || record[colName] === undefined)
          ) {
            record[colName] = uuidv7();
          }
        }

        if (record.createdAt === undefined) {
          record.createdAt = now;
        }
        record.updatedAt = now;
      }
    }

    return await this.runWithRuntimeWriteLease(
      async () =>
        await this.knexInstance(tableName).insert(
          Array.isArray(data) ? records : records[0],
        ),
      tableName,
    );
  }

  async runWithLockedRecord<T>(
    table: string,
    id: string | number,
    callback: () => Promise<T>,
  ): Promise<T> {
    const run = async (trx: Knex.Transaction): Promise<T> => {
      const signal = getIoAbortSignal();
      if (signal?.aborted) throw new Error('Operation aborted');
      const onAbort = () => {
        if (!trx.isCompleted()) void trx.rollback().catch(() => {});
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      try {
        const row = await trx(table)
          .where('id', id)
          .forUpdate()
          .first()
          .timeout(30000, { cancel: true });
        if (!row)
          throw new BadRequestException('updateLocked record not found');
        if (signal?.aborted) throw new Error('Operation aborted');
        return await callback();
      } finally {
        signal?.removeEventListener('abort', onAbort);
      }
    };
    const active = this.knexContext.getStore();
    if (active && 'commit' in active) return run(active as Knex.Transaction);
    return this.transaction(run);
  }

  async transaction(
    callback: (trx: Knex.Transaction) => Promise<any>,
  ): Promise<any> {
    const knexInstance = this.getKnexForWrite();
    return await this.runWithRuntimeWriteLease(
      async () =>
        await knexInstance.transaction(async (trx) => {
          serializeTransactionClient(trx);
          return this.knexContext.run(trx, async () => callback(trx));
        }),
      'transaction',
    );
  }

  getSystemKnex(): Knex {
    return this.getKnexForWrite() as Knex;
  }

  getUnscopedWriteKnex(): Knex {
    if (!this.knexInstance) {
      throw new Error('Knex instance not initialized. Call init first.');
    }
    return this.replicationManager?.getMasterKnex() || this.knexInstance;
  }

  private async runWithRuntimeWriteLease<T>(
    callback: () => Promise<T>,
    context: string,
  ): Promise<T> {
    if (this.dbType !== 'mysql') return callback();
    return this.lazyRef.mySqlRuntimeWriteBarrierService.runWithWriteLease(
      callback,
      context,
    );
  }

  async runWithTransaction<T>(
    trx: Knex.Transaction,
    callback: () => Promise<T>,
  ): Promise<T> {
    serializeTransactionClient(trx);
    return await this.knexContext.run(trx, callback);
  }

  async parseResult(
    result: any,
    tableName: string,
    runHooks: boolean = true,
  ): Promise<any> {
    if (!result || !tableName) {
      return result;
    }

    if (runHooks) {
      await this.hookManager.runHooks('beforeSelect', null, tableName);
    }

    const activeMetadata = this.lazyRef.runtimeRegistryService?.getMetadata?.();
    if (activeMetadata && typeof activeMetadata === 'object') {
      const descriptor = this.getActiveParseDescriptor(
        activeMetadata,
        tableName,
      );
      if (!descriptor) {
        return result;
      }

      let parsed: any;
      if (
        descriptor.simpleJsonFields.length === 0 &&
        descriptor.relationTargets.size === 0 &&
        !descriptor.hasDefinitionTables
      ) {
        parsed = result;
      } else if (Array.isArray(result)) {
        parsed = result;
        for (let i = 0; i < result.length; i++) {
          const record = result[i];
          const next = this.parseRecordSync(
            record,
            descriptor,
            activeMetadata,
          );
          if (next !== record) {
            if (parsed === result) parsed = result.slice();
            parsed[i] = next;
          }
        }
      } else if (typeof result === 'object' && !Buffer.isBuffer(result)) {
        parsed = this.parseRecordSync(result, descriptor, activeMetadata);
      } else {
        parsed = result;
      }

      if (runHooks) {
        parsed = await this.hookManager.runHooks(
          'afterSelect',
          tableName,
          parsed,
        );
      }

      return parsed;
    }

    const columnTypes =
      this.columnTypesMap.get(tableName) ??
      (await this.loadColumnTypesForTable(tableName));

    if (!columnTypes) {
      return result;
    }

    let parsed: any;
    if (Array.isArray(result)) {
      parsed = await Promise.all(
        result.map((record) =>
          this.parseRecord(record, columnTypes, tableName),
        ),
      );
    } else if (typeof result === 'object' && !Buffer.isBuffer(result)) {
      parsed = await this.parseRecord(result, columnTypes, tableName);
    } else {
      parsed = result;
    }

    if (runHooks) {
      parsed = await this.hookManager.runHooks(
        'afterSelect',
        tableName,
        parsed,
      );
    }

    return parsed;
  }

  private getActiveParseDescriptor(
    metadata: any,
    tableName: string,
  ): TableParseDescriptor | null {
    let cache = this.parseDescriptorCache.get(metadata);
    if (!cache) {
      let hasDefinitionTables = false;
      if (metadata.tables?.keys) {
        for (const key of metadata.tables.keys()) {
          if (typeof key === 'string' && key.endsWith('_definition')) {
            hasDefinitionTables = true;
            break;
          }
        }
      } else if (Array.isArray(metadata.tablesList)) {
        for (const t of metadata.tablesList) {
          if (typeof t?.name === 'string' && t.name.endsWith('_definition')) {
            hasDefinitionTables = true;
            break;
          }
        }
      }
      cache = {
        byTable: new Map<string, TableParseDescriptor | null>(),
        hasDefinitionTables,
      };
      this.parseDescriptorCache.set(metadata, cache);
    }
    if (cache.byTable.has(tableName)) {
      return cache.byTable.get(tableName) ?? null;
    }

    const tableMeta =
      metadata.tables?.get?.(tableName) ??
      metadata.tablesList?.find?.((t: any) => t?.name === tableName) ??
      null;
    if (
      !tableMeta?.columns ||
      !Array.isArray(tableMeta.columns) ||
      tableMeta.columns.length === 0
    ) {
      cache.byTable.set(tableName, null);
      return null;
    }

    const simpleJsonFields: string[] = [];
    for (const col of tableMeta.columns) {
      if (col?.name && col?.type === 'simple-json') {
        simpleJsonFields.push(col.name);
      }
    }
    const relationTargets = new Map<string, string>();
    for (const rel of tableMeta.relations ?? []) {
      const prop = rel?.propertyName;
      if (!prop) continue;
      const target =
        rel?.targetTableName ||
        (typeof rel?.targetTable === 'string'
          ? rel.targetTable
          : rel?.targetTable?.name);
      if (typeof target === 'string' && target.length > 0) {
        relationTargets.set(prop, target);
      }
    }

    const descriptor: TableParseDescriptor = {
      simpleJsonFields,
      relationTargets,
      hasDefinitionTables: cache.hasDefinitionTables,
    };
    cache.byTable.set(tableName, descriptor);
    return descriptor;
  }

  private resolveActiveRelationTarget(
    relationName: string,
    descriptor: TableParseDescriptor,
  ): string | null {
    if (relationName.endsWith('_definition')) {
      return relationName;
    }
    if (relationName.endsWith('s')) {
      const singular = relationName.slice(0, -1);
      if (singular.endsWith('_definition')) {
        return singular;
      }
    }
    return descriptor.relationTargets.get(relationName) ?? null;
  }

  private parseRecordSync(
    record: any,
    descriptor: TableParseDescriptor,
    metadata: any,
  ): any {
    if (!record || typeof record !== 'object' || Buffer.isBuffer(record)) {
      return record;
    }

    let parsed = record;

    for (const fieldName of descriptor.simpleJsonFields) {
      const fieldValue = parsed[fieldName];
      if (typeof fieldValue === 'string' && fieldValue.trim() !== '') {
        try {
          const decoded = JSON.parse(fieldValue);
          if (parsed === record) parsed = { ...record };
          parsed[fieldName] = decoded;
        } catch {}
      }
    }

    for (const key in parsed) {
      if (!Object.prototype.hasOwnProperty.call(parsed, key)) continue;
      const value = parsed[key];
      if (
        !value ||
        typeof value !== 'object' ||
        Buffer.isBuffer(value) ||
        value instanceof Date
      ) {
        continue;
      }

      if (!Array.isArray(value)) {
        if (value.id !== undefined || value.createdAt !== undefined) {
          const nestedTableName = this.resolveActiveRelationTarget(
            key,
            descriptor,
          );
          if (nestedTableName) {
            const nestedDescriptor = this.getActiveParseDescriptor(
              metadata,
              nestedTableName,
            );
            if (nestedDescriptor) {
              const next = this.parseRecordSync(
                value,
                nestedDescriptor,
                metadata,
              );
              if (next !== value) {
                if (parsed === record) parsed = { ...record };
                parsed[key] = next;
              }
            }
          }
        }
      } else if (
        value.length > 0 &&
        value[0] &&
        typeof value[0] === 'object' &&
        value[0].id !== undefined
      ) {
        const nestedTableName = this.resolveActiveRelationTarget(
          key,
          descriptor,
        );
        if (nestedTableName) {
          const nestedDescriptor = this.getActiveParseDescriptor(
            metadata,
            nestedTableName,
          );
          if (nestedDescriptor) {
            let nextArr = value;
            for (let i = 0; i < value.length; i++) {
              const item = value[i];
              const nextItem = this.parseRecordSync(
                item,
                nestedDescriptor,
                metadata,
              );
              if (nextItem !== item) {
                if (nextArr === value) nextArr = value.slice();
                nextArr[i] = nextItem;
              }
            }
            if (nextArr !== value) {
              if (parsed === record) parsed = { ...record };
              parsed[key] = nextArr;
            }
          }
        }
      }
    }

    return parsed;
  }

  private async autoParseJsonFields(
    result: any,
    queryContext?: any,
  ): Promise<any> {
    if (!result) {
      return result;
    }

    const tableName =
      queryContext?.table || queryContext?.__knexQueryUid?.split('.')[0];

    if (!tableName || !this.columnTypesMap.has(tableName)) {
      return result;
    }

    const columnTypes = this.columnTypesMap.get(tableName)!;

    if (Array.isArray(result)) {
      return Promise.all(
        result.map((record) =>
          this.parseRecord(record, columnTypes, tableName),
        ),
      );
    }

    if (typeof result === 'object' && !Buffer.isBuffer(result)) {
      return this.parseRecord(result, columnTypes, tableName);
    }

    return result;
  }

  private columnTypesLoading = new Map<string, Promise<Map<string, string> | undefined>>();
  private relationTargetMap = new Map<string, string | null>();
  private relationTargetLoading = new Map<string, Promise<string | null>>();

  private async loadColumnTypesForTable(
    tableName: string,
  ): Promise<Map<string, string> | undefined> {
    const cached = this.columnTypesMap.get(tableName);
    if (cached) {
      return cached;
    }

    const inTransaction = Boolean(this.knexContext.getStore());
    if (!inTransaction) {
      const existing = this.columnTypesLoading.get(tableName);
      if (existing) return existing;
    }

    const load = async (): Promise<Map<string, string> | undefined> => {
      try {
        const registry = this.lazyRef.runtimeRegistryService;
        const registryActive = Boolean(registry?.getMetadata?.());
        const cachedMeta = registryActive
          ? (registry?.getTableMetadata?.(tableName) ?? null)
          : (registry?.getTableMetadata?.(tableName) ??
            (await this.lazyRef.metadataCacheService?.getTableMetadata?.(
              tableName,
            )));
        if (cachedMeta?.columns && Array.isArray(cachedMeta.columns)) {
          const columnTypes = new Map<string, string>();
          for (const col of cachedMeta.columns) {
            if (col?.name && col?.type) {
              columnTypes.set(col.name, col.type);
            }
          }
          if (columnTypes.size > 0) {
            if (!inTransaction) {
              this.columnTypesMap.set(tableName, columnTypes);
            }
            return columnTypes;
          }
        }
        if (registryActive) {
          return undefined;
        }

        const connection = this.getActiveKnex();
        const tableDef = await connection('enfyra_table')
          .where('name', tableName)
          .first();

        if (!tableDef) {
          return undefined;
        }

        const columns = await connection('enfyra_column')
          .where('tableId', tableDef.id)
          .select('name', 'type');

        const columnTypes = new Map<string, string>();
        for (const col of columns) {
          columnTypes.set(col.name, col.type);
        }

        if (!inTransaction) {
          this.columnTypesMap.set(tableName, columnTypes);
        }
        return columnTypes;
      } catch (error) {
        if (this.knexContext.getStore()) throw error;
        this.logger.error(
          `[loadColumnTypesForTable] Error loading columnTypes for ${tableName}:`,
          error,
        );
        return undefined;
      } finally {
        if (!inTransaction) {
          this.columnTypesLoading.delete(tableName);
        }
      }
    };

    if (inTransaction) {
      return load();
    }

    const promise = Promise.resolve().then(load);
    this.columnTypesLoading.set(tableName, promise);
    return promise;
  }

  private async parseRecord(
    record: any,
    columnTypes: Map<string, string>,
    tableName?: string,
  ): Promise<any> {
    if (!record || typeof record !== 'object') {
      return record;
    }

    const parsed = { ...record };

    for (const [fieldName, fieldType] of columnTypes) {
      if (fieldType === 'simple-json') {
        const fieldValue = parsed[fieldName];

        if (fieldValue === null || fieldValue === undefined) {
          continue;
        }

        if (typeof fieldValue === 'string') {
          if (fieldValue.trim() === '') {
            continue;
          }

          try {
            parsed[fieldName] = JSON.parse(fieldValue);
          } catch (e) {}
        }
      }
    }

    if (tableName) {
      for (const [key, value] of Object.entries(parsed)) {
        if (
          value &&
          typeof value === 'object' &&
          !Array.isArray(value) &&
          !Buffer.isBuffer(value)
        ) {
          const valueAny = value as any;
          if (valueAny.id !== undefined || valueAny.createdAt !== undefined) {
            const nestedTableName = await this.getTargetTableNameFromRelation(
              key,
              tableName,
            );
            if (nestedTableName) {
              const nestedColumnTypes =
                this.columnTypesMap.get(nestedTableName) ??
                (await this.loadColumnTypesForTable(nestedTableName));
              if (nestedColumnTypes) {
                parsed[key] = await this.parseRecord(
                  value,
                  nestedColumnTypes,
                  nestedTableName,
                );
              }
            }
          }
        } else if (
          Array.isArray(value) &&
          value.length > 0 &&
          typeof value[0] === 'object'
        ) {
          const firstItem = value[0] as any;
          if (firstItem.id !== undefined) {
            const nestedTableName = await this.getTargetTableNameFromRelation(
              key,
              tableName,
            );
            if (nestedTableName) {
              const nestedColumnTypes =
                this.columnTypesMap.get(nestedTableName) ??
                (await this.loadColumnTypesForTable(nestedTableName));
              if (nestedColumnTypes) {
                parsed[key] = await Promise.all(
                  value.map((item) =>
                    this.parseRecord(item, nestedColumnTypes, nestedTableName),
                  ),
                );
              }
            }
          }
        }
      }
    }

    return parsed;
  }

  private async getTargetTableNameFromRelation(
    relationName: string,
    parentTableName: string,
  ): Promise<string | null> {
    if (relationName.endsWith('_definition')) {
      return relationName;
    }
    if (relationName.endsWith('s')) {
      const singular = relationName.slice(0, -1);
      if (singular.endsWith('_definition')) {
        return singular;
      }
    }

    const registry = this.lazyRef.runtimeRegistryService;
    if (registry?.getMetadata?.()) {
      const tableMetadata = registry.getTableMetadata?.(parentTableName);
      const relation = tableMetadata?.relations?.find?.(
        (r: any) => r.propertyName === relationName,
      );
      const targetTableName =
        relation?.targetTableName ||
        (typeof relation?.targetTable === 'string'
          ? relation.targetTable
          : relation?.targetTable?.name);
      return typeof targetTableName === 'string' && targetTableName.length > 0
        ? targetTableName
        : null;
    }

    const inTransaction = Boolean(this.knexContext.getStore());
    const cacheKey = `${parentTableName}.${relationName}`;
    if (!inTransaction) {
      const inflight = this.relationTargetLoading.get(cacheKey);
      if (inflight) {
        return inflight;
      }
    }

    const resolveTarget = async (): Promise<string | null> => {
      try {
        const tableMetadata =
          this.lazyRef.runtimeRegistryService?.getTableMetadata?.(
            parentTableName,
          ) ??
          (await this.lazyRef.metadataCacheService?.getTableMetadata?.(
            parentTableName,
          ));
        if (tableMetadata?.relations) {
          const relation = tableMetadata.relations.find(
            (r: any) => r.propertyName === relationName,
          );
          const targetTableName =
            relation?.targetTableName ||
            (typeof relation?.targetTable === 'string'
              ? relation.targetTable
              : relation?.targetTable?.name);
          if (
            typeof targetTableName === 'string' &&
            targetTableName.length > 0
          ) {
            return targetTableName;
          }
        }

        if (!inTransaction && this.relationTargetMap.has(cacheKey)) {
          return this.relationTargetMap.get(cacheKey)!;
        }
        const connection = this.getActiveKnex();
        const tableDef = await connection('enfyra_table')
          .where('name', parentTableName)
          .first();

        if (!tableDef) {
          if (!inTransaction) this.relationTargetMap.set(cacheKey, null);
          return null;
        }

        const relationDef = await connection('enfyra_relation')
          .where('sourceTableId', tableDef.id)
          .where('propertyName', relationName)
          .first();

        if (!relationDef) {
          if (!inTransaction) this.relationTargetMap.set(cacheKey, null);
          return null;
        }

        const targetTableDef = await connection('enfyra_table')
          .where('id', relationDef.targetTableId)
          .first();

        const resolved = targetTableDef?.name ?? null;
        if (!inTransaction) this.relationTargetMap.set(cacheKey, resolved);
        return resolved;
      } catch (error) {
        if (this.knexContext.getStore()) throw error;
        this.logger.warn(
          `[getTargetTableNameFromRelation] Failed to resolve relation '${relationName}' from '${parentTableName}'`,
        );
        return null;
      } finally {
        if (!inTransaction) {
          this.relationTargetLoading.delete(cacheKey);
        }
      }
    };

    if (inTransaction) {
      return resolveTarget();
    }

    const lookupPromise = Promise.resolve().then(resolveTarget);
    this.relationTargetLoading.set(cacheKey, lookupPromise);
    return lookupPromise;
  }

  async runWithPolicy<T>(
    policyCheck: (
      tableName: string,
      operation: 'create' | 'update' | 'delete',
      data: any,
    ) => Promise<void>,
    callback: () => Promise<T>,
  ): Promise<T> {
    return this.policyServiceContext.run({ check: policyCheck }, callback);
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
      policy: this.policyServiceContext.getStore() || null,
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
      return await this.policyServiceContext.run(
        snapshot.policy,
        runWithFieldPermission,
      );
    }
    return await runWithFieldPermission();
  }

  private needsCascadeTransaction(
    tableName: string,
    operation: 'insert' | 'update',
    data: any,
  ): boolean {
    if (this.hookManager?.hasCustomWriteHooks?.(operation)) {
      return true;
    }
    const meta =
      this.lazyRef?.runtimeRegistryService?.getTableMetadata?.(tableName);
    if (!meta) return true;
    const relations = meta.relations;
    if (!Array.isArray(relations) || relations.length === 0) {
      return false;
    }
    const rows = Array.isArray(data) ? data : [data];
    for (const row of rows) {
      if (!row || typeof row !== 'object') continue;
      for (const rel of relations) {
        const prop = rel?.propertyName;
        if (!prop || !(prop in row)) continue;
        if (
          rel.type === 'many-to-many' ||
          rel.type === 'one-to-many' ||
          rel.type === 'one-to-one'
        ) {
          return true;
        }
        const value = row[prop];
        if (
          value !== null &&
          typeof value === 'object' &&
          !(value instanceof Date) &&
          !Buffer.isBuffer(value)
        ) {
          const keys = Object.keys(value);
          if (keys.some((k) => k !== 'id')) {
            return true;
          }
        }
      }
    }
    return false;
  }

  private async runCascadeWrite<T>(
    tableName: string,
    operation: 'insert' | 'update',
    data: any,
    trx: Knex | Knex.Transaction | undefined,
    execute: (
      connection: Knex | Knex.Transaction,
      cascadeMap: Map<string, any>,
    ) => Promise<T>,
  ): Promise<T> {
    const existingConnection = trx || this.knexContext.getStore();
    const existingPolicy = this.policyServiceContext.getStore() || null;
    const runWithConnection = (connection: Knex | Knex.Transaction) => {
      const cascadeMap = new Map<string, any>();
      const invoke = () =>
        this.knexContext.run(connection, () =>
          this.cascadeContext.run(cascadeMap, () =>
            execute(connection, cascadeMap),
          ),
        );
      return existingPolicy
        ? this.policyServiceContext.run(existingPolicy, invoke)
        : invoke();
    };
    if (existingConnection) {
      return await runWithConnection(existingConnection);
    }
    if (this.needsCascadeTransaction(tableName, operation, data)) {
      return await this.transaction((activeTrx) =>
        runWithConnection(activeTrx),
      );
    }
    return await this.runWithRuntimeWriteLease(
      () => runWithConnection(this.getKnexForWrite()),
      `${operation}WithCascade:${tableName}`,
    );
  }

  async insertWithCascade(
    tableName: string,
    data: any,
    trx?: Knex | Knex.Transaction,
  ): Promise<any> {
    return await this.runCascadeWrite(
      tableName,
      'insert',
      data,
      trx,
      (connection, cascadeMap) =>
        new KnexEntityManager(
          connection,
          this.hookManager.getHooks(),
          this.dbType,
          cascadeMap,
        ).insert(tableName, data),
    );
  }

  async insertManyWithCascade(
    tableName: string,
    rows: any[],
    trx?: Knex | Knex.Transaction,
  ): Promise<any[]> {
    return await this.runCascadeWrite(
      tableName,
      'insert',
      rows,
      trx,
      (connection, cascadeMap) =>
        new KnexEntityManager(
          connection,
          this.hookManager.getHooks(),
          this.dbType,
          cascadeMap,
        ).insertMany(tableName, rows),
    );
  }

  async updateWithCascade(
    tableName: string,
    recordId: any,
    data: any,
    trx?: Knex | Knex.Transaction,
  ): Promise<void> {
    return await this.runCascadeWrite(
      tableName,
      'update',
      data,
      trx,
      (connection, cascadeMap) =>
        new KnexEntityManager(
          connection,
          this.hookManager.getHooks(),
          this.dbType,
          cascadeMap,
        ).update(tableName, recordId, data),
    );
  }
}
