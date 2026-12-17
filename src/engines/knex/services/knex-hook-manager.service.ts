import { Logger } from '../../../shared/logger';
import { Knex } from 'knex';
import { AsyncLocalStorage } from 'async_hooks';
import { v7 as uuidv7 } from 'uuid';
import { RuntimeRegistryService } from '../../cache';
import { CascadeHandler } from '../utils/cascade-handler';
import { FieldStripper } from '../utils/field-stripper';
import { RelationTransformer } from '../utils/relation-transformer';
import { stringifyRecordJsonFields } from '../utils/json-parser';
import { ReplicationManager } from './replication-manager.service';
import { getForeignKeyColumnName, getIoAbortSignal } from '@enfyra/kernel';
import {
  decryptResultFields,
  encryptRecordFields,
} from '../../../shared/utils/encrypted-field.util';
import type { KnexQueryOptions } from '../types/knex-extended.types';
import { serializeTransactionClient } from '../utils/transaction-serializer.util';

type HookRegistry = {
  beforeInsert: Array<(tableName: string, data: any) => any>;
  afterInsert: Array<(tableName: string, result: any) => any>;
  afterInsertMany: Array<
    (
      tableName: string,
      entries: Array<{ recordId: any; contextData: any }>,
    ) => any
  >;
  beforeUpdate: Array<(tableName: string, data: any) => any>;
  afterUpdate: Array<(tableName: string, result: any) => any>;
  beforeDelete: Array<(tableName: string, criteria: any) => any>;
  afterDelete: Array<(tableName: string, result: any) => any>;
  beforeSelect: Array<(qb: any, tableName: string) => any>;
  afterSelect: Array<(tableName: string, result: any) => any>;
};
type HookEvent = keyof HookRegistry;
type HookHandler<E extends HookEvent> = HookRegistry[E][number];

export class KnexHookManagerService {
  private readonly logger = new Logger(KnexHookManagerService.name);
  private dbType!: string;
  private knexContext!: AsyncLocalStorage<Knex | Knex.Transaction>;
  private cascadeContext!: AsyncLocalStorage<Map<string, any>>;

  private hooks: HookRegistry = {
    beforeInsert: [],
    afterInsert: [],
    afterInsertMany: [],
    beforeUpdate: [],
    afterUpdate: [],
    beforeDelete: [],
    afterDelete: [],
    beforeSelect: [],
    afterSelect: [],
  };
  private defaultHookCounts: Partial<Record<HookEvent, number>> = {};

  private cascadeHandler!: CascadeHandler;
  private fieldStripper!: FieldStripper;
  private relationTransformer!: RelationTransformer;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly replicationManager: ReplicationManager | undefined;
  private readonly junctionTablesCache = new WeakMap<object, Set<string>>();

  constructor(deps: {
    runtimeRegistryService: RuntimeRegistryService;
    replicationManager?: ReplicationManager;
  }) {
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.replicationManager = deps.replicationManager;
  }

  initialize(
    dbType: string,
    knexInstance: Knex,
    knexContext: AsyncLocalStorage<Knex | Knex.Transaction>,
    cascadeContext: AsyncLocalStorage<Map<string, any>>,
    policyContext: AsyncLocalStorage<{
      check: (
        tableName: string,
        operation: 'create' | 'update' | 'delete',
        data: any,
      ) => Promise<void>;
    }>,
    fieldPermissionContext: AsyncLocalStorage<{
      check: (
        tableName: string,
        action: 'create' | 'update',
        data: any,
      ) => Promise<void>;
    }>,
    getActiveKnex: () => Knex | Knex.Transaction,
    stripUnknownColumns: (tableName: string, data: any) => any,
    stripNonUpdatableFields: (tableName: string, data: any) => any,
    insertWithCascade: (
      tableName: string,
      data: any,
      trx?: Knex | Knex.Transaction,
    ) => any,
    updateWithCascade: (
      tableName: string,
      recordId: any,
      data: any,
      trx?: Knex | Knex.Transaction,
    ) => any,
    insertManyWithCascade?: (
      tableName: string,
      rows: any[],
      trx?: Knex | Knex.Transaction,
    ) => any,
  ) {
    this.dbType = dbType;
    this.knexContext = knexContext;
    this.cascadeContext = cascadeContext;

    this.cascadeHandler = new CascadeHandler(
      knexInstance,
      this.runtimeRegistryService,
      this.logger,
      stripUnknownColumns,
      stripNonUpdatableFields,
      insertWithCascade,
      updateWithCascade,
      () => policyContext.getStore() || null,
      () => fieldPermissionContext.getStore() || null,
      insertManyWithCascade,
    );

    this.fieldStripper = new FieldStripper(this.runtimeRegistryService);
    this.relationTransformer = new RelationTransformer(
      this.runtimeRegistryService,
      this.logger,
    );

    this.registerDefaultHooks(
      knexInstance,
      knexContext,
      cascadeContext,
      policyContext,
      getActiveKnex,
    );
  }

  registerDefaultHooks(
    knexInstance: Knex,
    knexContext: AsyncLocalStorage<Knex | Knex.Transaction>,
    cascadeContext: AsyncLocalStorage<Map<string, any>>,
    policyContext: AsyncLocalStorage<{
      check: (
        tableName: string,
        operation: 'create' | 'update' | 'delete',
        data: any,
      ) => Promise<void>;
    }>,
    getActiveKnex: () => Knex | Knex.Transaction,
  ) {
    this.addHook('beforeInsert', async (tableName, data) => {
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata) return data;

      const pkColumn = tableMetadata.columns.find((col: any) => col.isPrimary);
      if (!pkColumn || pkColumn.type !== 'uuid') return data;

      const pkName = pkColumn.name;

      if (Array.isArray(data)) {
        return data.map((record) => {
          if (
            !record[pkName] ||
            record[pkName] === null ||
            record[pkName] === undefined
          ) {
            return { ...record, [pkName]: uuidv7() };
          }
          return record;
        });
      }

      if (
        !data[pkName] ||
        data[pkName] === null ||
        data[pkName] === undefined
      ) {
        return { ...data, [pkName]: uuidv7() };
      }

      return data;
    });

    this.addHook('beforeInsert', async (tableName, data) => {
      const originalRelationData: any = {};

      if (typeof data === 'object' && !Array.isArray(data)) {
        for (const key in data) {
          const value = data[key];
          if (Array.isArray(value)) {
            originalRelationData[key] = value;
          } else if (
            value &&
            typeof value === 'object' &&
            !Buffer.isBuffer(value) &&
            !(value instanceof Date)
          ) {
            originalRelationData[key] = value;
          }
        }
      }

      const activeCascadeMap = cascadeContext.getStore() || new Map();
      if (Object.keys(originalRelationData).length > 0) {
        activeCascadeMap.set(tableName, {
          relationData: originalRelationData,
          operation: 'insert',
        });
      } else {
        activeCascadeMap.delete(tableName);
      }

      if (Array.isArray(data)) {
        return Promise.all(
          data.map((record) => this.transformRelationsToFK(tableName, record)),
        );
      }
      return this.transformRelationsToFK(tableName, data);
    });

    this.addHook('beforeInsert', async (tableName, data) => {
      if (Array.isArray(data)) {
        return Promise.all(
          data.map((record) =>
            this.fieldStripper.stripUnknownColumns(tableName, record),
          ),
        );
      }
      return this.fieldStripper.stripUnknownColumns(tableName, data);
    });

    this.addHook('beforeInsert', async (tableName, data) => {
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata) return data;

      if (Array.isArray(data)) {
        return data.map((record) =>
          stringifyRecordJsonFields(record, tableMetadata),
        );
      }
      return stringifyRecordJsonFields(data, tableMetadata);
    });

    this.addHook('beforeInsert', async (tableName, data) => {
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata?.columns) return data;

      if (Array.isArray(data)) {
        return data.map((record) =>
          encryptRecordFields(record, tableMetadata.columns),
        );
      }
      return encryptRecordFields(data, tableMetadata.columns);
    });

    this.addHook('beforeInsert', async (tableName, data) => {
      if (this.isJunctionTable(tableName)) return data;

      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata?.columns) return data;

      const hasCreatedAt = tableMetadata.columns.some(
        (c: any) => c.name === 'createdAt',
      );
      const hasUpdatedAt = tableMetadata.columns.some(
        (c: any) => c.name === 'updatedAt',
      );

      if (!hasCreatedAt && !hasUpdatedAt) return data;

      const now = getActiveKnex().raw('CURRENT_TIMESTAMP');
      if (Array.isArray(data)) {
        return data.map((record) => {
          const {
            createdAt: _createdAt,
            updatedAt: _updatedAt,
            created_at: _created_at,
            updated_at: _updated_at,
            CreatedAt: _CreatedAt,
            UpdatedAt: _UpdatedAt,
            ...cleanRecord
          } = record;
          const result: any = { ...cleanRecord };
          if (hasCreatedAt) result.createdAt = now;
          if (hasUpdatedAt) result.updatedAt = now;
          return result;
        });
      }
      const {
        createdAt: _createdAt,
        updatedAt: _updatedAt,
        created_at: _created_at,
        updated_at: _updated_at,
        CreatedAt: _CreatedAt,
        UpdatedAt: _UpdatedAt,
        ...cleanData
      } = data;
      const result: any = { ...cleanData };
      if (hasCreatedAt) result.createdAt = now;
      if (hasUpdatedAt) result.updatedAt = now;
      return result;
    });

    const cascadeAfterInsert = async (tableName: string, result: any) => {
      await this.handleCascadeRelations(tableName, result);
      return result;
    };
    (cascadeAfterInsert as any).batchedByAfterInsertMany = true;
    this.addHook('afterInsert', cascadeAfterInsert);

    this.addHook('afterInsertMany', async (tableName, entries) => {
      await this.handleCascadeRelationsBatch(tableName, entries);
      return entries;
    });

    this.addHook('beforeUpdate', async (tableName, data) => {
      const originalRelationData: any = {};
      const recordId = data.id;

      if (typeof data === 'object' && !Array.isArray(data)) {
        for (const key in data) {
          const value = data[key];
          if (Array.isArray(value)) {
            originalRelationData[key] = value;
          } else if (
            value &&
            typeof value === 'object' &&
            !Buffer.isBuffer(value) &&
            !(value instanceof Date)
          ) {
            originalRelationData[key] = value;
          }
        }
      }

      const activeCascadeMap = cascadeContext.getStore() || new Map();
      if (Object.keys(originalRelationData).length > 0) {
        activeCascadeMap.set(tableName, {
          relationData: originalRelationData,
          recordId,
          operation: 'update',
        });
      } else {
        activeCascadeMap.delete(tableName);
      }

      await this.syncManyToManyRelations(tableName, data);
      return this.transformRelationsToFK(tableName, data);
    });

    this.addHook('beforeUpdate', async (tableName, data) => {
      if (!data?.id) return data;

      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata?.uniques || !tableMetadata?.relations) return data;

      const uniques = Array.isArray(tableMetadata.uniques)
        ? tableMetadata.uniques
        : Object.values(tableMetadata.uniques || {});

      for (const unique of uniques) {
        const uniqueCols = Array.isArray(unique) ? unique : [unique];

        const uniqueRelations = uniqueCols
          .map((col: string) => {
            const rel = tableMetadata.relations.find(
              (r: any) =>
                r.propertyName === col ||
                r.foreignKeyColumn === col ||
                getForeignKeyColumnName(r.propertyName) === col,
            );
            return rel;
          })
          .filter(Boolean);

        if (uniqueRelations.length === 0) continue;

        const allNullable = uniqueRelations.every(
          (r: any) => r.isNullable !== false,
        );
        if (!allNullable) continue;

        const allPresentWithValue = uniqueRelations.every((r: any) => {
          const fk =
            r.foreignKeyColumn || getForeignKeyColumnName(r.propertyName);
          const fkCol = tableMetadata.columns?.find?.(
            (c: any) => c?.name === fk,
          );
          if (fkCol?.isUpdatable === false) return false;
          return fk in data && data[fk] != null;
        });
        if (!allPresentWithValue) continue;

        const query = getActiveKnex()(tableName).whereNot('id', data.id);
        const nullSet: Record<string, null> = {};

        for (const r of uniqueRelations) {
          const fk =
            r.foreignKeyColumn || getForeignKeyColumnName(r.propertyName);
          query.andWhere(fk, data[fk]);
          nullSet[fk] = null;
        }

        await query.update(nullSet);
      }

      return data;
    });

    this.addHook('beforeUpdate', (tableName, data) => {
      return this.fieldStripper.stripUnknownColumns(tableName, data);
    });

    this.addHook('beforeUpdate', async (tableName, data) => {
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata) return data;
      return stringifyRecordJsonFields(data, tableMetadata);
    });

    this.addHook('beforeUpdate', async (tableName, data) => {
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata?.columns) return data;
      return encryptRecordFields(data, tableMetadata.columns);
    });

    this.addHook('beforeUpdate', (tableName, data) => {
      const {
        createdAt: _createdAt,
        updatedAt: _updatedAt,
        created_at: _created_at,
        updated_at: _updated_at,
        CreatedAt: _CreatedAt,
        UpdatedAt: _UpdatedAt,
        ...updateData
      } = data;
      return this.fieldStripper.stripNonUpdatableFields(tableName, updateData);
    });

    this.addHook('beforeUpdate', async (tableName, data) => {
      if (this.isJunctionTable(tableName)) return data;
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata?.columns) return data;

      const hasUpdatedAt = tableMetadata.columns.some(
        (c: any) => c.name === 'updatedAt',
      );
      if (!hasUpdatedAt) return data;

      return {
        ...data,
        updatedAt: getActiveKnex().raw('CURRENT_TIMESTAMP'),
      };
    });

    this.addHook('afterUpdate', async (tableName: string, result: any) => {
      const activeCascadeMap = cascadeContext.getStore() || new Map();
      const context = activeCascadeMap.get(tableName);
      if (!context) {
        return result;
      }

      const { recordId } = context;
      await this.handleCascadeRelations(tableName, recordId);
      return result;
    });

    this.addHook('afterSelect', async (tableName, result) => {
      const tableMetadata =
        this.runtimeRegistryService.getTableMetadata(tableName);
      if (!tableMetadata?.columns) return result;
      return decryptResultFields(result, tableMetadata.columns);
    });

    this.defaultHookCounts = {
      beforeInsert: this.hooks.beforeInsert.length,
      afterInsert: this.hooks.afterInsert.length,
      beforeUpdate: this.hooks.beforeUpdate.length,
      afterUpdate: this.hooks.afterUpdate.length,
    };
  }

  hasCustomWriteHooks(operation: 'insert' | 'update'): boolean {
    if (operation === 'insert') {
      return (
        this.hooks.beforeInsert.length >
          (this.defaultHookCounts.beforeInsert ?? 0) ||
        this.hooks.afterInsert.length >
          (this.defaultHookCounts.afterInsert ?? 0)
      );
    }
    return (
      this.hooks.beforeUpdate.length >
        (this.defaultHookCounts.beforeUpdate ?? 0) ||
      this.hooks.afterUpdate.length > (this.defaultHookCounts.afterUpdate ?? 0)
    );
  }

  addHook<E extends HookEvent>(event: E, handler: HookHandler<E>): void {
    if (!this.hooks[event]) throw new Error(`Unknown hook event: ${event}`);
    (this.hooks[event] as HookHandler<E>[]).push(handler);
  }

  removeHook<E extends HookEvent>(event: E, handler: HookHandler<E>): void {
    const hooks = this.hooks[event] as HookHandler<E>[];
    const index = hooks.indexOf(handler);
    if (index > -1) hooks.splice(index, 1);
  }

  async runHooks(event: HookEvent, ...args: any[]): Promise<any> {
    let result = args[args.length - 1];
    for (const hook of this.hooks[event]) {
      result = await Promise.resolve((hook as (...a: any[]) => any)(...args));
      args[args.length - 1] = result;
    }
    return result;
  }

  wrapQueryBuilder(
    qb: any,
    currentKnex: Knex,
    getKnexForWrite: () => Knex,
    knexContext: AsyncLocalStorage<Knex | Knex.Transaction>,
    cascadeContext: AsyncLocalStorage<Map<string, any>>,
    options: KnexQueryOptions = {},
    runWithWriteLease: <T>(
      context: string,
      run: () => Promise<T>,
    ) => Promise<T> = async (_context, run) => run(),
  ): any {
    const runHooks = (event: HookEvent, ...args: any[]) =>
      this.runHooks(event, ...args);
    const originalInsert = qb.insert;
    const originalUpdate = qb.update;
    const originalDelete = qb.delete || qb.del;
    const originalThen = qb.then;
    const tableName = qb._single?.table;

    const getMasterQueryBuilder = () => {
      const activeTransaction = knexContext.getStore();
      const hasActiveTrx = Boolean(
        activeTransaction && 'commit' in activeTransaction,
      );
      const targetKnex = hasActiveTrx
        ? activeTransaction!
        : this.replicationManager
          ? getKnexForWrite()
          : currentKnex;
      if (currentKnex === targetKnex) {
        return qb;
      }
      const baseWriteKnex = this.replicationManager
        ? getKnexForWrite()
        : currentKnex;
      const samePoolClient =
        !this.replicationManager ||
        currentKnex === baseWriteKnex ||
        Boolean(
          (currentKnex as any)?.client &&
            (targetKnex as any)?.client &&
            (currentKnex as any).client === (targetKnex as any).client,
        );
      if (
        samePoolClient &&
        hasActiveTrx &&
        typeof qb.transacting === 'function'
      ) {
        return qb.transacting(activeTransaction);
      }
      if (typeof targetKnex !== 'function') {
        return qb;
      }
      const newQb: any = (targetKnex as any)(tableName);
      if (qb._statements?.length) {
        newQb._statements = [...qb._statements];
      }
      if (qb._single && typeof qb._single === 'object') {
        newQb._single = { ...qb._single, table: tableName };
      }
      for (const flag of [
        '_boolFlag',
        '_joinFlag',
        '_notFlag',
        '_asColumnFlag',
        '_timeout',
        '_cancelOnTimeout',
        '_debug',
        '_clearGrouping',
        '_options',
        '_queryContext',
      ] as const) {
        if (qb[flag] !== undefined) {
          newQb[flag] =
            qb[flag] && typeof qb[flag] === 'object'
              ? Array.isArray(qb[flag])
                ? [...qb[flag]]
                : { ...qb[flag] }
              : qb[flag];
        }
      }
      return newQb;
    };

    const ensureTransaction = async <T>(run: () => Promise<T>): Promise<T> => {
      const activeTransaction = knexContext.getStore();
      if (activeTransaction && 'commit' in activeTransaction) {
        return run();
      }
      const writeKnex = getKnexForWrite();
      return writeKnex.transaction(async (trx) => {
        serializeTransactionClient(trx);
        const signal = getIoAbortSignal();
        let onAbort: (() => void) | undefined;
        if (signal) {
          if (signal.aborted) throw new Error('Operation aborted');
          onAbort = () => {
            if (!trx.isCompleted()) trx.rollback().catch(() => {});
          };
          signal.addEventListener('abort', onAbort, { once: true });
        }
        try {
          return await knexContext.run(trx, run);
        } finally {
          if (signal && onAbort) {
            signal.removeEventListener('abort', onAbort);
          }
        }
      });
    };

    const hasWriteHooks = (before: HookEvent, after: HookEvent) =>
      this.hooks[before].length > 0 || this.hooks[after].length > 0;

    qb.insert = async function (data: any, ...rest: any[]) {
      const cascadeMap = new Map<string, any>();
      const runInsert = () =>
        cascadeContext.run(cascadeMap, async () => {
          const masterQb = getMasterQueryBuilder();
          const processedData = await runHooks('beforeInsert', tableName, data);
          const result = await originalInsert.call(
            masterQb,
            processedData,
            ...rest,
          );
          return runHooks('afterInsert', tableName, result);
        });
      return runWithWriteLease(String(tableName ?? 'insert'), () =>
        hasWriteHooks('beforeInsert', 'afterInsert')
          ? ensureTransaction(runInsert)
          : runInsert(),
      );
    };

    qb.update = async function (data: any, ...rest: any[]) {
      const cascadeMap = new Map<string, any>();
      const runUpdate = () =>
        cascadeContext.run(cascadeMap, async () => {
          const masterQb = getMasterQueryBuilder();
          const processedData = await runHooks('beforeUpdate', tableName, data);
          const result = await originalUpdate.call(
            masterQb,
            processedData,
            ...rest,
          );
          return runHooks('afterUpdate', tableName, result);
        });
      return runWithWriteLease(String(tableName ?? 'update'), () =>
        hasWriteHooks('beforeUpdate', 'afterUpdate')
          ? ensureTransaction(runUpdate)
          : runUpdate(),
      );
    };

    qb.delete = qb.del = async function (...args: any[]) {
      const runDelete = async () => {
        const masterQb = getMasterQueryBuilder();
        await runHooks('beforeDelete', tableName, args);
        const result = await originalDelete.call(masterQb, ...args);
        return runHooks('afterDelete', tableName, result);
      };
      return runWithWriteLease(String(tableName ?? 'delete'), () =>
        hasWriteHooks('beforeDelete', 'afterDelete')
          ? ensureTransaction(runDelete)
          : runDelete(),
      );
    };

    qb.then = function (onFulfilled: any, onRejected: any) {
      const signal = getIoAbortSignal();

      const runSelect = async () => {
        if (signal?.aborted) {
          throw new Error('Operation aborted');
        }
        if (!options.skipMetadataHooks) {
          await runHooks('beforeSelect', this, tableName);
        }
        if (signal?.aborted) {
          throw new Error('Operation aborted');
        }

        const result = await originalThen.call(this, (value: any) => value);
        if (options.skipMetadataHooks || signal?.aborted) {
          return result;
        }

        const processedResult = await runHooks(
          'afterSelect',
          tableName,
          result,
        );
        if (signal?.aborted) {
          return processedResult;
        }
        return processedResult;
      };

      return runSelect().then(
        (result) => {
          return onFulfilled ? onFulfilled(result) : result;
        },
        (error) => {
          if (onRejected) {
            return onRejected(error);
          }
          throw error;
        },
      );
    };

    return qb;
  }

  getHooks() {
    return this.hooks;
  }

  private async handleCascadeRelations(
    tableName: string,
    recordId: any,
  ): Promise<void> {
    const connection = this.knexContext.getStore();
    const cascadeMap = this.cascadeContext.getStore() || new Map();
    return this.cascadeHandler.handleCascadeRelations(
      tableName,
      recordId,
      cascadeMap,
      connection,
    );
  }

  private async handleCascadeRelationsBatch(
    tableName: string,
    entries: Array<{ recordId: any; contextData: any }>,
  ): Promise<void> {
    const connection = this.knexContext.getStore();
    const cascadeMap = this.cascadeContext.getStore() || new Map();
    return this.cascadeHandler.handleCascadeRelationsBatch(
      tableName,
      entries,
      cascadeMap,
      connection,
    );
  }

  private isJunctionTable(tableName: string): boolean {
    const metadata = this.runtimeRegistryService.getMetadata();
    if (!metadata || typeof metadata !== 'object') return false;

    let junctionTables = this.junctionTablesCache.get(metadata);
    if (!junctionTables) {
      junctionTables = new Set<string>();
      const tables =
        Array.from(metadata.tables?.values?.() || []) ||
        metadata.tablesList ||
        [];
      for (const table of tables) {
        if (!table.relations) continue;
        for (const rel of table.relations) {
          if (
            rel.type === 'many-to-many' &&
            typeof rel.junctionTableName === 'string'
          ) {
            junctionTables.add(rel.junctionTableName);
          }
        }
      }
      this.junctionTablesCache.set(metadata, junctionTables);
    }

    return junctionTables.has(tableName);
  }

  private async transformRelationsToFK(
    tableName: string,
    data: any,
  ): Promise<any> {
    return this.relationTransformer.transformRelationsToFK(tableName, data);
  }

  private async syncManyToManyRelations(
    tableName: string,
    data: any,
  ): Promise<void> {
    return this.cascadeHandler.syncManyToManyRelations(tableName, data);
  }
}
