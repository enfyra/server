import { DatabaseConfigService } from '../../../shared/services';
import { Logger } from '../../../shared/logger';
import { QueryBuilderService } from '@enfyra/kernel';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import { bootstrapVerboseLog } from '../utils/bootstrap-logging.util';
import { getSqlJunctionMetadata } from '../../../domain/bootstrap/utils/sql-junction-metadata.util';
import { replaceSqlJunctionRows } from '../../../domain/bootstrap/utils/sql-junction-writer.util';
import { getSqlJunctionPhysicalNames } from '../../../modules/table-management/utils/sql-junction-naming.util';
import { isCanonicalTableRoutePath } from '../../../domain/bootstrap/utils/canonical-table-route.util';
import { BootstrapDefinitionService } from './bootstrap-definition.service';
import { toExactDataMigrationWhere } from '../../../domain/bootstrap/utils/data-migration-filter.util';
import { deleteMongoMetadataRecords } from '../utils/delete-mongo-metadata-records.util';

interface InitOld {
  [tableName: string]: any | any[];
  _deletedTables?: string[];
  _deletedRecords?: { table: string; filter: Record<string, any> }[];
}

const RELATION_FIELD_PREFIXES = [
  'publicMethods',
  'skipRoleGuardMethods',
  'availableMethods',
];

export class DataMigrationService {
  private readonly logger = new Logger(DataMigrationService.name);
  private readonly queryBuilderService: QueryBuilderService;
  private readonly bootstrapDefinitionService: BootstrapDefinitionService;
  private initOld: InitOld | null = null;
  private methodIdByNameCache: Map<string, any> | null = null;
  private junctionMetadataCache = new Map<
    string,
    { junctionTable: string; sourceColumn: string; targetColumn: string }
  >();
  private mongoTableIdsCache: { routeId: any; methodId: any } | null = null;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    bootstrapDefinitionService?: BootstrapDefinitionService;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.bootstrapDefinitionService =
      deps.bootstrapDefinitionService ?? new BootstrapDefinitionService();
  }

  private loadDeclarations(): InitOld {
    // Read through every time: the definition service swaps in the version-scoped
    // declarations during boot, and caching the pre-resolution value here would
    // silently drop them.
    const dataMigration = this.bootstrapDefinitionService.getDataMigration();
    if (Object.keys(dataMigration).length > 0 && !this.initOld) {
      this.verbose(
        `Loaded data-migration.ts with ${Object.keys(dataMigration).length} table(s) to migrate`,
      );
    }
    this.initOld = dataMigration;
    return dataMigration;
  }

  hasMigrations(): boolean {
    const initOld = this.loadDeclarations();
    if (!initOld) return false;
    const dataKeys = Object.keys(initOld).filter((k) => !k.startsWith('_'));
    return (
      dataKeys.length > 0 ||
      (initOld._deletedTables?.length ?? 0) > 0 ||
      (initOld._deletedRecords?.length ?? 0) > 0
    );
  }

  async runMigrations(): Promise<boolean> {
    if (!this.hasMigrations()) {
      this.verbose('No data migrations to run');
      return false;
    }

    if (this.queryBuilderService.runWithTelemetryContext) {
      return await this.queryBuilderService.runWithTelemetryContext(
        'migration',
        () => this.runMigrationBatch(),
      );
    }
    return await this.runMigrationBatch();
  }

  private resetRunCaches(): void {
    this.methodIdByNameCache = null;
    this.junctionMetadataCache.clear();
    this.mongoTableIdsCache = null;
  }

  async assertTargetState(): Promise<void> {
    if (!this.hasMigrations()) return;
    this.resetRunCaches();
    try {
      for (const tableName of this.initOld!._deletedTables ?? []) {
        const count = await this.countRawRecords(tableName, {});
        if (count > 0) {
          throw new Error(
            `Data migration target mismatch: ${tableName} still contains ${count} record(s)`,
          );
        }
      }

      for (const { table, filter } of this.initOld!._deletedRecords ?? []) {
        const exactWhere = this.toExactDeleteWhere(filter);
        if (!exactWhere || Object.keys(exactWhere).length === 0) {
          throw new Error(
            `Data migration target mismatch: ${table} has an unsupported delete filter`,
          );
        }
        const count = await this.countRawRecords(table, exactWhere);
        if (count > 0) {
          throw new Error(
            `Data migration target mismatch: ${table} still contains ${count} deleted record(s)`,
          );
        }
      }

      for (const [tableName, records] of Object.entries(this.initOld!)) {
        if (tableName.startsWith('_')) continue;
        const recordsArray = Array.isArray(records) ? records : [records];
        for (const migrationRecord of recordsArray) {
          await this.assertRecordTarget(tableName, migrationRecord);
        }
      }

      await this.assertCustomRouteMainTablesCleared();
    } finally {
      this.resetRunCaches();
    }
  }

  private async runMigrationBatch(): Promise<boolean> {
    this.resetRunCaches();
    try {
      this.verbose('Running data migrations from data-migration.ts...');
      let mutated = false;

      if (
        this.initOld!._deletedTables &&
        this.initOld!._deletedTables.length > 0
      ) {
        await this.deleteTableData(this.initOld!._deletedTables);
        mutated = true;
      }

      if (
        this.initOld!._deletedRecords &&
        this.initOld!._deletedRecords.length > 0
      ) {
        const deleted = await this.deleteRecords(this.initOld!._deletedRecords);
        if (deleted > 0) mutated = true;
      }

      let totalMigrated = 0;
      for (const [tableName, records] of Object.entries(this.initOld!)) {
        if (tableName.startsWith('_')) continue;
        const count = await this.migrateTable(tableName, records);
        totalMigrated += count;
      }

      totalMigrated += await this.clearCustomRouteMainTables();
      if (totalMigrated > 0) mutated = true;

      this.verbose(
        `Data migrations completed: ${totalMigrated} record(s) migrated`,
      );
      return mutated;
    } finally {
      this.resetRunCaches();
    }
  }

  private async deleteTableData(tableNames: string[]): Promise<void> {
    this.verbose(`Deleting data from ${tableNames.length} table(s)...`);
    for (const tableName of tableNames) {
      try {
        await this.queryBuilderService.delete(tableName, { where: [] });
        this.verbose(`Deleted all data from ${tableName}`);
      } catch (error) {
        throw new Error(
          `Failed to delete data from ${tableName}: ${getErrorMessage(error)}`,
        );
      }
    }
  }

  private async deleteRecords(
    records: { table: string; filter: Record<string, any> }[],
  ): Promise<number> {
    let totalDeleted = 0;
    for (const { table, filter } of records) {
      try {
        const exactWhere = this.toExactDeleteWhere(filter);
        if (!exactWhere || Object.keys(exactWhere).length === 0) {
          throw new Error(
            `Unsupported delete filter for ${table}: only non-empty exact scalar or _eq filters are supported`,
          );
        }

        let count = 0;
        if (DatabaseConfigService.instanceIsMongoDb()) {
          const db = this.queryBuilderService.getMongoDb();
          if (
            ['enfyra_route', 'enfyra_menu', 'enfyra_graphql'].includes(table)
          ) {
            count = await deleteMongoMetadataRecords(db, table, exactWhere);
          } else {
            count = (await db.collection(table).deleteMany(exactWhere))
              .deletedCount;
          }
        } else {
          count = await this.queryBuilderService
            .getKnex()(table)
            .where(exactWhere)
            .delete();
        }
        totalDeleted += count;
        if (count > 0) {
          this.verbose(`Deleted ${count} record(s) from ${table}`);
        }
      } catch (error) {
        throw new Error(
          `Failed to delete records from ${table}: ${getErrorMessage(error)}`,
        );
      }
    }
    return totalDeleted;
  }

  private toExactDeleteWhere(
    filter: Record<string, any>,
  ): Record<string, any> | null {
    return toExactDataMigrationWhere(filter);
  }

  private async migrateTable(
    tableName: string,
    records: any | any[],
  ): Promise<number> {
    const recordsArray = Array.isArray(records) ? records : [records];
    let migratedCount = 0;
    const idField = DatabaseConfigService.getPkField();

    for (const oldRecord of recordsArray) {
      try {
        const uniqueFilter = this.getUniqueFilter(tableName, oldRecord);
        if (!uniqueFilter) {
          this.logger.debug(
            `Skipping ${tableName}: no unique identifier for record`,
          );
          continue;
        }

        const existing = await this.queryBuilderService.find({
          table: tableName,
          filter: uniqueFilter,
          limit: 1,
          fields: [idField],
        });

        if (!existing.data || existing.data.length === 0) {
          this.logger.debug(
            `Record not found in ${tableName}, skipping migration`,
          );
          continue;
        }

        const existingId = existing.data[0][idField];
        const { newRecord, relationUpdates } = this.transformRecord(
          tableName,
          oldRecord,
        );
        await this.normalizeRouteMainTable(tableName, newRecord);

        if (Object.keys(newRecord).length > 0) {
          await this.queryBuilderService.update(
            tableName,
            { where: [{ field: idField, operator: '=', value: existingId }] },
            newRecord,
          );
        }

        if (Object.keys(relationUpdates).length > 0) {
          await this.updateRelations(tableName, existingId, relationUpdates);
        }

        migratedCount++;
        this.logger.debug(`Migrated record in ${tableName}`);
      } catch (error) {
        throw new Error(
          `Failed to migrate record in ${tableName}: ${getErrorMessage(error)}`,
        );
      }
    }

    if (migratedCount > 0) {
      this.verbose(`Migrated ${migratedCount} record(s) in ${tableName}`);
    }

    return migratedCount;
  }

  private async assertRecordTarget(
    tableName: string,
    migrationRecord: any,
  ): Promise<void> {
    const uniqueFilter = this.getUniqueFilter(tableName, migrationRecord);
    if (!uniqueFilter) {
      throw new Error(
        `Data migration target mismatch: ${tableName} record has no unique identifier`,
      );
    }
    const idField = DatabaseConfigService.getPkField();
    const { newRecord, relationUpdates } = this.transformRecord(
      tableName,
      migrationRecord,
    );
    await this.normalizeRouteMainTable(tableName, newRecord);
    const current = await this.findRawMigrationRecord(tableName, uniqueFilter);
    if (!current) return;
    const mismatchedFields = Object.entries(newRecord)
      .filter(
        ([field, expected]) => !this.valuesEquivalent(expected, current[field]),
      )
      .map(([field]) => field);
    if (mismatchedFields.length > 0) {
      throw new Error(
        `Data migration target mismatch: ${tableName} differs on ${mismatchedFields.join(', ')}`,
      );
    }

    if (
      tableName === 'enfyra_route' &&
      Object.keys(relationUpdates).length > 0
    ) {
      await this.assertRouteMethodRelationTargets(
        current[idField],
        relationUpdates,
      );
    }
  }

  private async findRawMigrationRecord(
    tableName: string,
    uniqueFilter: Record<string, any>,
  ): Promise<any> {
    const exactWhere = this.toExactDeleteWhere(uniqueFilter);
    const isMongoDB = DatabaseConfigService.instanceIsMongoDb();
    if (exactWhere) {
      return isMongoDB
        ? await this.queryBuilderService
            .getMongoDb()
            .collection(tableName)
            .findOne(exactWhere)
        : await this.queryBuilderService
            .getKnex()(tableName)
            .where(exactWhere)
            .first();
    }

    const conditions = Array.isArray(uniqueFilter._and)
      ? uniqueFilter._and
      : [];
    const valueOf = (field: string): any =>
      conditions.find((condition: any) => condition[field])?.[field]?._eq;
    const relatedTableName =
      uniqueFilter.table?.name?._eq ??
      conditions.find((condition: any) => condition.table)?.table?.name?._eq;
    if (tableName === 'enfyra_graphql' && relatedTableName) {
      if (isMongoDB) {
        const db = this.queryBuilderService.getMongoDb();
        const table = await db
          .collection('enfyra_table')
          .findOne({ name: relatedTableName });
        return table
          ? db.collection(tableName).findOne({ table: table._id })
          : null;
      }
      const knex = this.queryBuilderService.getKnex();
      const table = await knex('enfyra_table')
        .select('id')
        .where({ name: relatedTableName })
        .first();
      return table
        ? knex(tableName).where({ tableId: table.id }).first()
        : null;
    }

    if (tableName === 'enfyra_route_method_config') {
      const routePath = conditions.find((condition: any) => condition.route)?.route?.path?._eq;
      const methodName = conditions.find((condition: any) => condition.method)?.method?.name?._eq;
      if (routePath && methodName) {
        if (isMongoDB) {
          const db = this.queryBuilderService.getMongoDb();
          const route = await db.collection('enfyra_route').findOne({ path: routePath });
          const method = await db.collection('enfyra_method').findOne({ name: methodName });
          return route && method
            ? db.collection(tableName).findOne({ route: route._id, method: method._id })
            : null;
        }
        return this.queryBuilderService.getKnex()(`${tableName} as config`)
          .join('enfyra_route as route', 'route.id', 'config.routeId')
          .join('enfyra_method as method', 'method.id', 'config.methodId')
          .select('config.*')
          .where({ 'route.path': routePath, 'method.name': methodName })
          .first();
      }
    }

    if (tableName === 'enfyra_column' && relatedTableName && valueOf('name')) {
      if (isMongoDB) {
        const db = this.queryBuilderService.getMongoDb();
        const table = await db
          .collection('enfyra_table')
          .findOne({ name: relatedTableName });
        return table
          ? db
              .collection(tableName)
              .findOne({ table: table._id, name: valueOf('name') })
          : null;
      }
      const knex = this.queryBuilderService.getKnex();
      const table = await knex('enfyra_table')
        .select('id')
        .where({ name: relatedTableName })
        .first();
      return table
        ? knex(tableName)
            .where({ tableId: table.id, name: valueOf('name') })
            .first()
        : null;
    }

    if (tableName !== 'enfyra_field_permission') {
      throw new Error(
        `Data migration target mismatch: ${tableName} has an unsupported unique filter`,
      );
    }

    const columnCondition = conditions.find(
      (condition: any) => condition.column,
    )?.column;
    const tableNameValue = columnCondition?.table?.name?._eq;
    const columnName = columnCondition?.name?._eq;
    if (!tableNameValue || !columnName) {
      throw new Error(
        `Data migration target mismatch: ${tableName} has an unsupported column filter`,
      );
    }

    if (isMongoDB) {
      const db = this.queryBuilderService.getMongoDb();
      const table = await db
        .collection('enfyra_table')
        .findOne({ name: tableNameValue });
      if (!table) return null;
      const column = await db.collection('enfyra_column').findOne({
        table: table._id,
        name: columnName,
      });
      if (!column) return null;
      return db.collection(tableName).findOne({
        action: valueOf('action'),
        role: valueOf('role'),
        column: column._id,
        description: valueOf('description'),
      });
    }

    const knex = this.queryBuilderService.getKnex();
    const table = await knex('enfyra_table')
      .select('id')
      .where({ name: tableNameValue })
      .first();
    if (!table) return null;
    const column = await knex('enfyra_column')
      .select('id')
      .where({ tableId: table.id, name: columnName })
      .first();
    if (!column) return null;
    return knex(tableName)
      .where({
        action: valueOf('action'),
        roleId: valueOf('role'),
        columnId: column.id,
        description: valueOf('description'),
      })
      .first();
  }

  private async assertRouteMethodRelationTargets(
    routeId: any,
    relationUpdates: Record<string, string[]>,
  ): Promise<void> {
    for (const [field, methodNames] of Object.entries(relationUpdates)) {
      if (!RELATION_FIELD_PREFIXES.includes(field)) continue;
      const expectedIds = (await this.resolveMethodIds(methodNames)).map(
        String,
      );
      let currentIds: string[];
      if (DatabaseConfigService.instanceIsMongoDb()) {
        const { junctionTable, sourceColumn, targetColumn } =
          await this.getMongoJunctionMetadata(field);
        const rows = await this.queryBuilderService
          .getMongoDb()
          .collection(junctionTable)
          .find({ [sourceColumn]: this.toObjectId(routeId) })
          .project({ [targetColumn]: 1 })
          .toArray();
        currentIds = rows.map((row: any) => String(row[targetColumn]));
      } else {
        const { junctionTable, sourceColumn, targetColumn } =
          await this.getCachedSqlJunctionMetadata(field);
        const rows = await this.queryBuilderService
          .getKnex()(junctionTable)
          .where(sourceColumn, routeId)
          .select(targetColumn);
        currentIds = rows.map((row: any) => String(row[targetColumn]));
      }
      if (this.idSetKey(currentIds) !== this.idSetKey(expectedIds)) {
        throw new Error(
          `Data migration target mismatch: enfyra_route.${field} differs from target`,
        );
      }
    }
  }

  private async countRawRecords(
    tableName: string,
    where: Record<string, any>,
  ): Promise<number> {
    if (DatabaseConfigService.instanceIsMongoDb()) {
      return this.queryBuilderService
        .getMongoDb()
        .collection(tableName)
        .countDocuments(where);
    }
    const result = await this.queryBuilderService
      .getKnex()(tableName)
      .where(where)
      .count({ count: '*' });
    return Number(result[0]?.count ?? 0);
  }

  private async assertCustomRouteMainTablesCleared(): Promise<void> {
    const isMongoDB = DatabaseConfigService.instanceIsMongoDb();
    const connection = isMongoDB
      ? this.queryBuilderService.getMongoDb()
      : this.queryBuilderService.getKnex();
    const routes = isMongoDB
      ? await connection
          .collection('enfyra_route')
          .find({}, { projection: { path: 1, mainTable: 1 } })
          .toArray()
      : await connection('enfyra_route').select('path', 'mainTableId');
    const tableIds = routes
      .map((route: any) => (isMongoDB ? route.mainTable : route.mainTableId))
      .filter(Boolean);
    const tables = isMongoDB
      ? await connection
          .collection('enfyra_table')
          .find({ _id: { $in: tableIds } }, { projection: { name: 1 } })
          .toArray()
      : await connection('enfyra_table')
          .select('id', 'name')
          .whereIn('id', tableIds);
    const tableNames = new Map<string, string>(
      tables.map(
        (table: any) =>
          [String(isMongoDB ? table._id : table.id), String(table.name)] as [
            string,
            string,
          ],
      ),
    );
    const mismatches = routes.filter((route: any) => {
      const tableId = isMongoDB ? route.mainTable : route.mainTableId;
      const tableName = tableNames.get(String(tableId));
      return tableName && !isCanonicalTableRoutePath(route.path, tableName);
    });
    if (mismatches.length > 0) {
      throw new Error(
        `Data migration target mismatch: ${mismatches.length} custom route(s) still reference mainTable`,
      );
    }
  }

  private valuesEquivalent(expected: any, current: any): boolean {
    if (typeof expected === 'boolean') {
      return (
        expected ===
        (current === true ||
          current === 1 ||
          String(current).toLowerCase() === 'true' ||
          String(current) === '1')
      );
    }
    if (typeof expected === 'number') {
      return Number(current) === expected;
    }
    return this.canonical(expected) === this.canonical(current);
  }

  private canonical(value: any): string {
    if (value instanceof ObjectId) return JSON.stringify(value.toHexString());
    if (Array.isArray(value)) {
      return `[${value.map((entry) => this.canonical(entry)).join(',')}]`;
    }
    if (value && typeof value === 'object') {
      return `{${Object.keys(value)
        .sort()
        .map((key) => `${JSON.stringify(key)}:${this.canonical(value[key])}`)
        .join(',')}}`;
    }
    if (
      typeof value === 'string' &&
      ((value.startsWith('{') && value.endsWith('}')) ||
        (value.startsWith('[') && value.endsWith(']')))
    ) {
      try {
        return this.canonical(JSON.parse(value));
      } catch {}
    }
    return JSON.stringify(value ?? null);
  }

  private idSetKey(values: string[]): string {
    return [...new Set(values)].sort().join('|');
  }

  private transformRecord(
    _tableName: string,
    oldRecord: any,
  ): { newRecord: any; relationUpdates: any } {
    const { _unique, ...data } = oldRecord;
    const relationUpdates: any = {};

    for (const field of RELATION_FIELD_PREFIXES) {
      if (Array.isArray(data[field])) {
        relationUpdates[field] = data[field];
        delete data[field];
      }
    }

    if (!DatabaseConfigService.instanceIsMongoDb()) {
      for (const [field, value] of Object.entries(data)) {
        if (value && typeof value === 'object') {
          data[field] = JSON.stringify(value);
        }
      }
    }

    return { newRecord: data, relationUpdates };
  }

  private async normalizeRouteMainTable(
    tableName: string,
    data: any,
  ): Promise<void> {
    if (tableName === 'enfyra_route' && data.mainTable) {
      const isMongoDB = DatabaseConfigService.instanceIsMongoDb();
      const mainTable = isMongoDB
        ? await this.queryBuilderService
            .getMongoDb()
            .collection('enfyra_table')
            .findOne({ name: data.mainTable })
        : await this.queryBuilderService
            .getKnex()('enfyra_table')
            .select('id', 'name')
            .where({ name: data.mainTable })
            .first();
      if (!mainTable) {
        this.logger.warn(
          `Table '${data.mainTable}' not found for route data migration`,
        );
        delete data.mainTable;
      } else if (isMongoDB) {
        const mainTableId = mainTable._id ?? mainTable.id;
        data.mainTable = this.normalizeMongoId(mainTableId);
      } else {
        data.mainTableId = mainTable.id;
        delete data.mainTable;
      }
    }
  }

  private async updateRelations(
    tableName: string,
    recordId: any,
    relationUpdates: any,
  ): Promise<void> {
    if (tableName === 'enfyra_route') {
      for (const [field, methodNames] of Object.entries(relationUpdates)) {
        if (
          field === 'publicMethods' ||
          field === 'skipRoleGuardMethods' ||
          field === 'availableMethods'
        ) {
          const methodIds = await this.resolveMethodIds(
            methodNames as string[],
          );
          if (DatabaseConfigService.instanceIsMongoDb()) {
            await this.updateMongoRouteMethodRelation(
              recordId,
              field,
              methodIds,
            );
            await this.syncMongoRouteMethodConfigFlag(
              recordId,
              field,
              methodIds,
            );
          } else {
            await this.updateSqlRouteMethodRelation(recordId, field, methodIds);
            await this.syncSqlRouteMethodConfigFlag(recordId, field, methodIds);
          }
          if (methodIds.length > 0) {
            this.verbose(`Linked ${methodIds.length} ${field} to route`);
          } else {
            this.verbose(`Cleared ${field} for route`);
          }
        }
      }
    }
  }

  private async clearCustomRouteMainTables(): Promise<number> {
    try {
      const isMongoDB = DatabaseConfigService.instanceIsMongoDb();
      const connection = isMongoDB
        ? this.queryBuilderService.getMongoDb()
        : this.queryBuilderService.getKnex();
      const routes = isMongoDB
        ? await connection
            .collection('enfyra_route')
            .find({}, { projection: { _id: 1, path: 1, mainTable: 1 } })
            .toArray()
        : await connection('enfyra_route').select('id', 'path', 'mainTableId');
      const tableIds = routes
        .map((route: any) => (isMongoDB ? route.mainTable : route.mainTableId))
        .filter(Boolean);
      const tables = isMongoDB
        ? await connection
            .collection('enfyra_table')
            .find({ _id: { $in: tableIds } }, { projection: { name: 1 } })
            .toArray()
        : await connection('enfyra_table')
            .select('id', 'name')
            .whereIn('id', tableIds);
      const tableNames = new Map<string, string>(
        tables.map(
          (table: any) =>
            [String(isMongoDB ? table._id : table.id), String(table.name)] as [
              string,
              string,
            ],
        ),
      );

      let cleared = 0;
      for (const route of routes) {
        const routeId = isMongoDB ? route._id : route.id;
        const tableId = isMongoDB ? route.mainTable : route.mainTableId;
        const tableName = tableNames.get(String(tableId));
        if (!tableName || isCanonicalTableRoutePath(route.path, tableName)) {
          continue;
        }
        if (isMongoDB) {
          await connection
            .collection('enfyra_route')
            .updateOne({ _id: routeId }, { $set: { mainTable: null } });
        } else {
          await connection('enfyra_route')
            .where({ id: routeId })
            .update({ mainTableId: null });
        }
        cleared++;
      }

      if (cleared > 0) {
        this.verbose(`Cleared mainTable from ${cleared} custom route(s)`);
      }
      return cleared;
    } catch (error) {
      throw new Error(
        `Failed to clear custom route mainTable links: ${getErrorMessage(error)}`,
      );
    }
  }

  private async resolveMethodIds(methodNames: string[]): Promise<any[]> {
    if (methodNames.length === 0) return [];
    if (!this.methodIdByNameCache) {
      const map = new Map<string, any>();
      if (DatabaseConfigService.instanceIsMongoDb()) {
        const idField = DatabaseConfigService.getPkField();
        const result = await this.queryBuilderService.find({
          table: 'enfyra_method',
          fields: [idField, 'name'],
          limit: -1,
        });
        for (const m of result.data ?? []) {
          const id = m._id || m.id;
          if (m.name && id != null) map.set(m.name, id);
        }
      } else {
        const rows = await this.queryBuilderService
          .getKnex()('enfyra_method')
          .select('id', 'name');
        for (const m of rows) {
          if (m.name && m.id != null) map.set(m.name, m.id);
        }
      }
      this.methodIdByNameCache = map;
    }
    return methodNames
      .map((name) => this.methodIdByNameCache!.get(name))
      .filter((id) => id != null);
  }

  private async getCachedSqlJunctionMetadata(field: string): Promise<{
    junctionTable: string;
    sourceColumn: string;
    targetColumn: string;
  }> {
    const key = `sql:${field}`;
    const cached = this.junctionMetadataCache.get(key);
    if (cached) return cached;
    const meta = await getSqlJunctionMetadata(this.queryBuilderService as any, {
      sourceTable: 'enfyra_route',
      propertyName: field,
      targetTable: 'enfyra_method',
    });
    this.junctionMetadataCache.set(key, meta);
    return meta;
  }

  private async updateSqlRouteMethodRelation(
    routeId: any,
    field: string,
    methodIds: any[],
  ): Promise<void> {
    const { junctionTable, sourceColumn, targetColumn } =
      await this.getCachedSqlJunctionMetadata(field);
    const existingRows = await this.queryBuilderService
      .getKnex()(junctionTable)
      .where(sourceColumn, routeId)
      .select(targetColumn);
    const existingIds = existingRows.map((row: any) => String(row[targetColumn]));
    if (this.idSetKey(existingIds) === this.idSetKey(methodIds.map(String))) {
      return;
    }
    try {
      await replaceSqlJunctionRows(this.queryBuilderService as any, {
        junctionTable,
        sourceColumn,
        targetColumn,
        sourceId: routeId,
        targetIds: methodIds,
      });
    } catch (error) {
      const rows = methodIds.map((methodId) => ({
        [sourceColumn]: routeId,
        [targetColumn]: methodId,
      }));
      throw new Error(
        `Failed to migrate enfyra_route.${field}: routeId=${String(routeId)}, methodIds=${JSON.stringify(methodIds)}, rows=${JSON.stringify(rows)}, junction=${junctionTable}(${sourceColumn},${targetColumn}): ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  private async updateMongoRouteMethodRelation(
    routeId: any,
    field: string,
    methodIds: any[],
  ): Promise<void> {
    const db = this.queryBuilderService.getMongoDb();
    const { junctionTable, sourceColumn, targetColumn } =
      await this.getMongoJunctionMetadata(field);
    const sourceId = this.toObjectId(routeId);
    const targetIds = methodIds.map((id) => this.toObjectId(id));
    try {
      const collection = db.collection(junctionTable);
      const existingRows = await collection
        .find({ [sourceColumn]: sourceId }, { projection: { [targetColumn]: 1 } })
        .toArray();
      const existingIds = existingRows.map((row: any) => String(row[targetColumn]));
      if (this.idSetKey(existingIds) === this.idSetKey(targetIds.map(String))) {
        return;
      }
      await collection.deleteMany({ [sourceColumn]: sourceId });
      if (targetIds.length === 0) return;
      await collection.insertMany(
        targetIds.map((methodId) => ({
          [sourceColumn]: sourceId,
          [targetColumn]: methodId,
        })),
        { ordered: false },
      );
    } catch (error) {
      const rows = targetIds.map((methodId) => ({
        [sourceColumn]: sourceId,
        [targetColumn]: methodId,
      }));
      throw new Error(
        `Failed to migrate enfyra_route.${field}: routeId=${String(routeId)}, methodIds=${JSON.stringify(methodIds.map(String))}, rows=${JSON.stringify(rows)}, junction=${junctionTable}(${sourceColumn},${targetColumn}): ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  private resolveRouteMethodConfigFlag(
    field: string,
  ): 'isPublic' | 'skipRoleGuard' | 'available' {
    if (field === 'publicMethods') return 'isPublic';
    if (field === 'skipRoleGuardMethods') return 'skipRoleGuard';
    return 'available';
  }

  private async syncSqlRouteMethodConfigFlag(
    routeId: any,
    field: string,
    methodIds: any[],
  ): Promise<void> {
    const knex = this.queryBuilderService.getKnex();
    if (!(await knex.schema.hasTable('enfyra_route_method_config'))) return;
    const flag = this.resolveRouteMethodConfigFlag(field);
    const allowed = new Set(methodIds.map(String));
    const rows = await knex('enfyra_route_method_config')
      .where('routeId', routeId)
      .select('id', 'methodId', flag);
    for (const row of rows) {
      const nextVal = allowed.has(String(row.methodId));
      const curVal = row[flag] === true || row[flag] === 1;
      if (curVal !== nextVal) {
        await knex('enfyra_route_method_config')
          .where('id', row.id)
          .update({ [flag]: nextVal });
      }
    }
  }

  private async syncMongoRouteMethodConfigFlag(
    routeId: any,
    field: string,
    methodIds: any[],
  ): Promise<void> {
    const db = this.queryBuilderService.getMongoDb();
    const flag = this.resolveRouteMethodConfigFlag(field);
    const sourceId = this.toObjectId(routeId);
    const allowed = new Set(methodIds.map((id) => String(this.toObjectId(id))));
    const collection = db.collection('enfyra_route_method_config');
    const rows = await collection
      .find({ route: sourceId }, { projection: { _id: 1, method: 1, [flag]: 1 } })
      .toArray();
    for (const row of rows) {
      const nextVal = allowed.has(String(row.method));
      if (Boolean(row[flag]) !== nextVal) {
        await collection.updateOne(
          { _id: row._id },
          { $set: { [flag]: nextVal } },
        );
      }
    }
  }

  private async getMongoJunctionMetadata(field: string): Promise<{
    junctionTable: string;
    sourceColumn: string;
    targetColumn: string;
  }> {
    const key = `mongo:${field}`;
    const cached = this.junctionMetadataCache.get(key);
    if (cached) return cached;
    const db = this.queryBuilderService.getMongoDb();
    if (!this.mongoTableIdsCache) {
      const [sourceTable, targetTable] = await Promise.all([
        db.collection('enfyra_table').findOne({ name: 'enfyra_route' }),
        db.collection('enfyra_table').findOne({ name: 'enfyra_method' }),
      ]);
      this.mongoTableIdsCache = {
        routeId: sourceTable?._id,
        methodId: targetTable?._id,
      };
    }
    const relation = await db.collection('enfyra_relation').findOne({
      sourceTable: this.mongoTableIdsCache.routeId,
      targetTable: this.mongoTableIdsCache.methodId,
      propertyName: field,
    });
    const fallback = getSqlJunctionPhysicalNames({
      sourceTable: 'enfyra_route',
      propertyName: field,
      targetTable: 'enfyra_method',
    });
    const meta = {
      junctionTable: relation?.junctionTableName || fallback.junctionTableName,
      sourceColumn:
        relation?.junctionSourceColumn || fallback.junctionSourceColumn,
      targetColumn:
        relation?.junctionTargetColumn || fallback.junctionTargetColumn,
    };
    this.junctionMetadataCache.set(key, meta);
    return meta;
  }

  private toObjectId(value: any): any {
    return this.normalizeMongoId(value);
  }

  private normalizeMongoId(value: any): any {
    if (value instanceof ObjectId) return value;
    if (typeof value === 'string' && ObjectId.isValid(value)) {
      return new ObjectId(value);
    }
    return value;
  }

  private getUniqueFilter(_tableName: string, record: any): any | null {
    if (record._unique) {
      return record._unique;
    }

    if (record.path) {
      return { path: { _eq: record.path } };
    }
    if (record.name) {
      return { name: { _eq: record.name } };
    }
    if (record.label && record.type) {
      return {
        _and: [
          { label: { _eq: record.label } },
          { type: { _eq: record.type } },
        ],
      };
    }
    if (record.key) {
      return { key: { _eq: record.key } };
    }
    if (record.eventName) {
      return { eventName: { _eq: record.eventName } };
    }

    return null;
  }

  private verbose(message: string): void {
    bootstrapVerboseLog(this.logger, message);
  }
}
