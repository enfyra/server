import { BaseTableProcessor } from './base-table-processor';
import { IQueryBuilder } from '../../shared/interfaces/query-builder.interface';
import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import {
  DEFAULT_REST_HANDLER_LOGIC,
  isCanonicalTableRoutePath,
} from '../utils/canonical-table-route.util';
import { DatabaseConfigService } from '../../../shared/services';
import { compileScriptSource } from '../../../shared/utils/script-code.util';
import { getSqlJunctionMetadata } from '../utils/sql-junction-metadata.util';
import { replaceSqlJunctionRows } from '../utils/sql-junction-writer.util';
import { getSqlJunctionPhysicalNames } from '../../../modules/table-management/utils/sql-junction-naming.util';
import { mapSequentially } from '../utils/map-sequentially.util';

const ROUTE_METHOD_RELATION_FIELDS = [
  'publicMethods',
  'skipRoleGuardMethods',
  'availableMethods',
] as const;

const compiledDefaultHandlerCache = new Map<string, string | null>();

function getCompiledDefaultHandlerLogic(methodName: string, logic: string): string | null {
  if (compiledDefaultHandlerCache.has(methodName)) {
    return compiledDefaultHandlerCache.get(methodName)!;
  }
  const compiled = compileScriptSource(logic, 'typescript');
  compiledDefaultHandlerCache.set(methodName, compiled);
  return compiled;
}

export class RouteDefinitionProcessor extends BaseTableProcessor {
  private readonly queryBuilderService: IQueryBuilder;

  constructor(deps: { queryBuilderService: IQueryBuilder }) {
    super();
    this.queryBuilderService = deps.queryBuilderService;
  }
  override async transformRecords(records: any[], _context?: any): Promise<any[]> {
    const isMongoDB = DatabaseConfigService.instanceIsMongoDb();
    const pkField = isMongoDB ? '_id' : 'id';
    const transformedRecords = await mapSequentially(
      records,
      async (record) => {
        const transformedRecord = { ...record };
        if (transformedRecord.description === undefined)
          transformedRecord.description = null;
        if (transformedRecord.icon === undefined)
          transformedRecord.icon = 'lucide:route';
        if (transformedRecord.isSystem === undefined)
          transformedRecord.isSystem = false;
        if (transformedRecord.isEnabled === undefined)
          transformedRecord.isEnabled = false;
        if (isMongoDB) {
          const now = new Date();
          if (!transformedRecord.createdAt) transformedRecord.createdAt = now;
          if (!transformedRecord.updatedAt) transformedRecord.updatedAt = now;
        }
        if (record.mainTable) {
          if (isMongoDB) {
            const mainTable = await this.queryBuilderService
              .getMongoDb()
              .collection('enfyra_table')
              .findOne({ name: record.mainTable });
            if (!mainTable) {
              this.logger.warn(
                `Table '${record.mainTable}' not found for route ${record.path}, skipping.`,
              );
              return null;
            }
            transformedRecord.mainTable = this.normalizeMongoId(mainTable._id);
          } else {
            const mainTable = await this.queryBuilderService
              .getKnex()('enfyra_table')
              .where({ name: record.mainTable })
              .first();
            if (!mainTable) {
              this.logger.warn(
                `Table '${record.mainTable}' not found for route ${record.path}, skipping.`,
              );
              return null;
            }
            transformedRecord.mainTableId = mainTable.id;
            delete transformedRecord.mainTable;
          }
        }
        if (record.publicMethods && Array.isArray(record.publicMethods)) {
          transformedRecord.publicMethods = await this.resolveMethodIds(
            record.publicMethods,
            isMongoDB,
            pkField,
          );
        }
        if (
          record.skipRoleGuardMethods &&
          Array.isArray(record.skipRoleGuardMethods)
        ) {
          transformedRecord.skipRoleGuardMethods = await this.resolveMethodIds(
            record.skipRoleGuardMethods,
            isMongoDB,
            pkField,
          );
        }
        if (record.availableMethods && Array.isArray(record.availableMethods)) {
          transformedRecord.availableMethods = await this.resolveMethodIds(
            record.availableMethods,
            isMongoDB,
            pkField,
          );
        }

        return transformedRecord;
      },
    );
    return transformedRecords.filter(Boolean);
  }

  private async resolveMethodIds(
    methodNames: string[],
    isMongoDB: boolean,
    pkField: string,
  ): Promise<any[]> {
    if (methodNames.length === 0) return [];
    if (isMongoDB) {
      const methods = await this.queryBuilderService
        .getMongoDb()
        .collection('enfyra_method')
        .find({ name: { $in: methodNames } })
        .project({ [pkField]: 1, name: 1 })
        .toArray();
      return methods.map((method: any) => method[pkField]).filter(Boolean);
    }

    const methods = await this.queryBuilderService
      .getKnex()('enfyra_method')
      .select(pkField, 'name')
      .whereIn('name', methodNames);
    return methods.map((method: any) => method[pkField]).filter(Boolean);
  }
  override async afterUpsert(
    record: any,
    isNew: boolean,
    context?: any,
  ): Promise<void> {
    if (!isNew && context?.updateExisting !== true) return;
    const isMongoDB = DatabaseConfigService.instanceIsMongoDb();
    await this.syncRouteMethodRelations(record, isMongoDB);
    if (!isNew) return;
    await this.ensureDefaultCrudHandlers(record, isMongoDB);
  }

  protected override prepareRecordForWrite(record: any, tableName: string): any {
    if (tableName !== 'enfyra_route') {
      return record;
    }

    const prepared = { ...record };
    for (const field of ROUTE_METHOD_RELATION_FIELDS) {
      delete prepared[field];
    }
    return prepared;
  }

  private async syncRouteMethodRelations(
    record: any,
    isMongoDB: boolean,
  ): Promise<void> {
    const routeId = await this.resolveRouteId(record, isMongoDB);
    if (!routeId) return;

    for (const field of ROUTE_METHOD_RELATION_FIELDS) {
      const methodIds = record[field];
      if (!Array.isArray(methodIds)) continue;

      const uniqueMethodIds = [...new Set(methodIds.filter(Boolean))];
      if (isMongoDB) {
        await this.syncMongoRouteMethodRelation(
          record,
          routeId,
          field,
          uniqueMethodIds,
        );
      } else {
        await this.syncSqlRouteMethodRelation(
          record,
          routeId,
          field,
          uniqueMethodIds,
        );
      }
    }
  }

  private async resolveRouteId(record: any, isMongoDB: boolean): Promise<any> {
    const routeId = record.id ?? record._id;
    if (routeId || !record.path) return routeId;

    if (isMongoDB) {
      const route = await this.queryBuilderService
        .getMongoDb()
        .collection('enfyra_route')
        .findOne({ path: record.path }, { projection: { _id: 1 } });
      return route?._id;
    }

    const route = await this.queryBuilderService
      .getKnex()('enfyra_route')
      .select('id')
      .where({ path: record.path })
      .first();
    return route?.id;
  }

  private async syncSqlRouteMethodRelation(
    record: any,
    routeId: any,
    field: (typeof ROUTE_METHOD_RELATION_FIELDS)[number],
    uniqueMethodIds: any[],
  ): Promise<void> {
    const { junctionTable, sourceColumn, targetColumn } =
      await getSqlJunctionMetadata(this.queryBuilderService, {
        sourceTable: 'enfyra_route',
        propertyName: field,
        targetTable: 'enfyra_method',
      });
    try {
      await replaceSqlJunctionRows(this.queryBuilderService, {
        junctionTable,
        sourceColumn,
        targetColumn,
        sourceId: routeId,
        targetIds: uniqueMethodIds,
      });
    } catch (error) {
      const rows = uniqueMethodIds.map((methodId) => ({
        [sourceColumn]: routeId,
        [targetColumn]: methodId,
      }));
      throw new Error(
        `Failed to sync enfyra_route.${field} for ${record.path}: routeId=${String(routeId)}, methodIds=${JSON.stringify(uniqueMethodIds)}, rows=${JSON.stringify(rows)}, junction=${junctionTable}(${sourceColumn},${targetColumn}): ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  private async syncMongoRouteMethodRelation(
    record: any,
    routeId: any,
    field: (typeof ROUTE_METHOD_RELATION_FIELDS)[number],
    uniqueMethodIds: any[],
  ): Promise<void> {
    const { junctionTable, sourceColumn, targetColumn } =
      await this.getMongoRouteMethodJunctionMetadata(field);
    const sourceId = this.normalizeMongoId(routeId);
    const targetIds = uniqueMethodIds.map((methodId) =>
      this.normalizeMongoId(methodId),
    );
    try {
      const collection = this.queryBuilderService
        .getMongoDb()
        .collection(junctionTable);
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
        `Failed to sync enfyra_route.${field} for ${record.path}: routeId=${String(routeId)}, methodIds=${JSON.stringify(uniqueMethodIds.map(String))}, rows=${JSON.stringify(rows)}, junction=${junctionTable}(${sourceColumn},${targetColumn}): ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  private async getMongoRouteMethodJunctionMetadata(
    field: (typeof ROUTE_METHOD_RELATION_FIELDS)[number],
  ): Promise<{
    junctionTable: string;
    sourceColumn: string;
    targetColumn: string;
  }> {
    const db = this.queryBuilderService.getMongoDb();
    const [routeTable, methodTable] = await Promise.all([
      db.collection('enfyra_table').findOne({ name: 'enfyra_route' }),
      db.collection('enfyra_table').findOne({ name: 'enfyra_method' }),
    ]);
    const relation = await db.collection('enfyra_relation').findOne({
      sourceTable: routeTable?._id,
      targetTable: methodTable?._id,
      propertyName: field,
    });
    const fallback = getSqlJunctionPhysicalNames({
      sourceTable: 'enfyra_route',
      propertyName: field,
      targetTable: 'enfyra_method',
    });
    return {
      junctionTable: relation?.junctionTableName || fallback.junctionTableName,
      sourceColumn:
        relation?.junctionSourceColumn || fallback.junctionSourceColumn,
      targetColumn:
        relation?.junctionTargetColumn || fallback.junctionTargetColumn,
    };
  }

  private normalizeMongoId(value: any): any {
    if (value instanceof ObjectId) return value;
    if (typeof value === 'string' && ObjectId.isValid(value)) {
      return new ObjectId(value);
    }
    return value;
  }

  async ensureMissingHandlers(): Promise<void> {
    const isMongoDB = DatabaseConfigService.instanceIsMongoDb();

    this.logger.log('[ensureMissingHandlers] Starting handler check...');

    const routes = isMongoDB
      ? await this.queryBuilderService
          .getMongoDb()
          .collection('enfyra_route')
          .find({ isEnabled: true })
          .toArray()
      : await this.queryBuilderService
          .getKnex()('enfyra_route')
          .where({ isEnabled: true });

    if (!routes || routes.length === 0) return;

    this.logger.log(
      `[ensureMissingHandlers] Found ${routes.length} enabled routes`,
    );

    const routeIds = routes
      .map((route: any) => DatabaseConfigService.getRecordId(route))
      .filter((id: any) => id != null);
    if (routeIds.length === 0) return;

    const unrouted = await this.deleteUnroutedHandlers(isMongoDB);
    if (unrouted > 0) {
      this.logger.warn(
        `[ensureMissingHandlers] Removed ${unrouted} handler(s) with NULL routeId (orphans from deleted routes)`,
      );
    }

    let totalOrphansRemoved = unrouted;
    const methodless = await this.deleteMethodlessHandlersBulk(
      routeIds,
      isMongoDB,
    );
    if (methodless > 0) {
      totalOrphansRemoved += methodless;
      this.logger.warn(
        `[ensureMissingHandlers] Removed ${methodless} handler(s) with NULL methodId across enabled routes`,
      );
    }

    const { tableNameById, methodNameById, methodIdByName } =
      await this.loadRouteHandlerLookupMaps(isMongoDB);
    const availableMethodIdsByRoute = await this.loadRouteAvailableMethodIds(
      routes,
      routeIds,
      isMongoDB,
    );
    const existingHandlerKeys = await this.loadExistingHandlerKeys(
      routeIds,
      isMongoDB,
    );

    const missingToInsert: Record<string, any>[] = [];
    for (const route of routes) {
      const routeId = DatabaseConfigService.getRecordId(route);
      if (routeId == null) continue;
      const routeIdStr = String(routeId);

      const mainTableValue = route.mainTable;
      let tableName: string | undefined;
      if (
        mainTableValue &&
        typeof mainTableValue === 'object' &&
        mainTableValue.name
      ) {
        tableName = mainTableValue.name;
      } else {
        const mainTableFk = isMongoDB
          ? mainTableValue
          : (route.mainTableId ?? mainTableValue?.id ?? mainTableValue?._id);
        if (mainTableFk == null) continue;
        tableName = tableNameById.get(String(mainTableFk));
      }
      if (!tableName || !isCanonicalTableRoutePath(route.path, tableName)) {
        continue;
      }

      const methodIds = availableMethodIdsByRoute.get(routeIdStr) ?? [];
      if (methodIds.length === 0) continue;

      const availableNames = [
        ...new Set(
          methodIds
            .map((methodId) => methodNameById.get(String(methodId)))
            .filter((name): name is string => Boolean(name)),
        ),
      ];
      if (availableNames.length === 0) continue;

      for (const methodName of availableNames) {
        const logic = DEFAULT_REST_HANDLER_LOGIC[methodName];
        if (!logic) continue;
        const methodKeyId = methodIdByName.get(methodName);
        if (methodKeyId == null) {
          this.logger.warn(`[${route.path}] Method row not found: ${methodName}`);
          continue;
        }
        const key = `${routeIdStr}:${String(methodKeyId)}`;
        if (existingHandlerKeys.has(key)) continue;
        existingHandlerKeys.add(key);

        if (isMongoDB) {
          missingToInsert.push({
            route: this.normalizeMongoId(routeId),
            method: this.normalizeMongoId(methodKeyId),
            sourceCode: logic,
            scriptLanguage: 'typescript',
            compiledCode: getCompiledDefaultHandlerLogic(methodName, logic),
            timeout: 30000,
          });
        } else {
          missingToInsert.push({
            routeId,
            methodId: methodKeyId,
            sourceCode: logic,
            scriptLanguage: 'typescript',
            compiledCode: getCompiledDefaultHandlerLogic(methodName, logic),
            timeout: 30000,
          });
        }
        this.logger.log(`   Default ${methodName} handler → ${route.path}`);
      }
    }

    if (missingToInsert.length > 0) {
      if (isMongoDB) {
        await this.queryBuilderService
          .getMongoDb()
          .collection('enfyra_route_handler')
          .insertMany(missingToInsert, { ordered: false });
      } else {
        for (const data of missingToInsert) {
          await this.queryBuilderService.insertWithOptions({
            table: 'enfyra_route_handler',
            data,
          });
        }
      }
    }

    if (totalOrphansRemoved > 0) {
      this.logger.warn(
        `[ensureMissingHandlers] Total orphan handlers removed: ${totalOrphansRemoved}`,
      );
    }
  }

  private async deleteMethodlessHandlersBulk(
    routeIds: any[],
    isMongoDB: boolean,
  ): Promise<number> {
    if (isMongoDB) {
      const db = this.queryBuilderService.getMongoDb();
      const result = await db.collection('enfyra_route_handler').deleteMany({
        route: { $in: routeIds.map((id) => this.normalizeMongoId(id)) },
        method: null,
      });
      return result.deletedCount || 0;
    }
    const knex = this.queryBuilderService.getKnex();
    return await knex('enfyra_route_handler')
      .whereIn('routeId', routeIds)
      .whereNull('methodId')
      .delete();
  }

  private async loadRouteHandlerLookupMaps(isMongoDB: boolean): Promise<{
    tableNameById: Map<string, string>;
    methodNameById: Map<string, string>;
    methodIdByName: Map<string, any>;
  }> {
    const [tables, methods] = isMongoDB
      ? await Promise.all([
          this.queryBuilderService
            .getMongoDb()
            .collection('enfyra_table')
            .find({}, { projection: { _id: 1, name: 1 } })
            .toArray(),
          this.queryBuilderService
            .getMongoDb()
            .collection('enfyra_method')
            .find({}, { projection: { _id: 1, name: 1 } })
            .toArray(),
        ])
      : await Promise.all([
          this.queryBuilderService.getKnex()('enfyra_table').select('id', 'name'),
          this.queryBuilderService.getKnex()('enfyra_method').select('id', 'name'),
        ]);

    const tableNameById = new Map<string, string>();
    for (const table of tables) {
      const id = isMongoDB ? (table._id ?? table.id) : table.id;
      if (id != null && table.name) {
        tableNameById.set(String(id), String(table.name));
      }
    }
    const methodNameById = new Map<string, string>();
    const methodIdByName = new Map<string, any>();
    for (const method of methods) {
      const id = isMongoDB ? (method._id ?? method.id) : method.id;
      if (id != null && method.name) {
        methodNameById.set(String(id), String(method.name));
        methodIdByName.set(String(method.name), id);
      }
    }
    return { tableNameById, methodNameById, methodIdByName };
  }

  private async loadRouteAvailableMethodIds(
    routes: any[],
    routeIds: any[],
    isMongoDB: boolean,
  ): Promise<Map<string, any[]>> {
    const byRoute = new Map<string, any[]>();
    const routesNeedingJunction: any[] = [];
    for (const route of routes) {
      const routeId = DatabaseConfigService.getRecordId(route);
      if (routeId == null) continue;
      const raw = route.availableMethods;
      if (Array.isArray(raw) && raw.length > 0) {
        byRoute.set(
          String(routeId),
          raw
            .map((method: any) => {
              if (method instanceof ObjectId) return method;
              if (typeof method === 'object' && method !== null) {
                return method.id ?? method._id;
              }
              return method;
            })
            .filter(Boolean),
        );
      } else {
        routesNeedingJunction.push(routeId);
      }
    }
    if (routesNeedingJunction.length === 0) return byRoute;

    if (isMongoDB) {
      const junction = getSqlJunctionPhysicalNames({
        sourceTable: 'enfyra_route',
        propertyName: 'availableMethods',
        targetTable: 'enfyra_method',
      });
      const rows = await this.queryBuilderService
        .getMongoDb()
        .collection(junction.junctionTableName)
        .find(
          {
            [junction.junctionSourceColumn]: {
              $in: routesNeedingJunction.map((id) => this.normalizeMongoId(id)),
            },
          },
          {
            projection: {
              [junction.junctionSourceColumn]: 1,
              [junction.junctionTargetColumn]: 1,
            },
          },
        )
        .toArray();
      for (const row of rows) {
        const key = String(row[junction.junctionSourceColumn]);
        const targetId = row[junction.junctionTargetColumn];
        if (targetId == null) continue;
        const list = byRoute.get(key) ?? [];
        list.push(targetId);
        byRoute.set(key, list);
      }
    } else {
      const { junctionTable, sourceColumn, targetColumn } =
        await getSqlJunctionMetadata(this.queryBuilderService, {
          sourceTable: 'enfyra_route',
          propertyName: 'availableMethods',
          targetTable: 'enfyra_method',
        });
      const rows = await this.queryBuilderService
        .getKnex()(junctionTable)
        .select(sourceColumn, targetColumn)
        .whereIn(sourceColumn, routesNeedingJunction);
      for (const row of rows) {
        const key = String(row[sourceColumn]);
        const targetId = row[targetColumn];
        if (targetId == null) continue;
        const list = byRoute.get(key) ?? [];
        list.push(targetId);
        byRoute.set(key, list);
      }
    }
    return byRoute;
  }

  private async loadExistingHandlerKeys(
    routeIds: any[],
    isMongoDB: boolean,
  ): Promise<Set<string>> {
    const keys = new Set<string>();
    const rows = isMongoDB
      ? await this.queryBuilderService
          .getMongoDb()
          .collection('enfyra_route_handler')
          .find(
            { route: { $in: routeIds.map((id) => this.normalizeMongoId(id)) } },
            { projection: { route: 1, method: 1 } },
          )
          .toArray()
      : await this.queryBuilderService
          .getKnex()('enfyra_route_handler')
          .select('routeId', 'methodId')
          .whereIn('routeId', routeIds);
    for (const row of rows) {
      const rId = isMongoDB ? row.route : row.routeId;
      const mId = isMongoDB ? row.method : row.methodId;
      if (rId != null && mId != null) {
        keys.add(`${String(rId)}:${String(mId)}`);
      }
    }
    return keys;
  }

  private async deleteUnroutedHandlers(isMongoDB: boolean): Promise<number> {
    if (isMongoDB) {
      const db = this.queryBuilderService.getMongoDb();
      const result = await db
        .collection('enfyra_route_handler')
        .deleteMany({ route: null });
      return result.deletedCount || 0;
    }
    const knex = this.queryBuilderService.getKnex();
    return await knex('enfyra_route_handler').whereNull('routeId').delete();
  }

  private async ensureDefaultCrudHandlers(
    record: any,
    isMongoDB: boolean,
  ): Promise<void> {
    const path = record.path;

    let tableName: string | undefined;
    const mainTableValue = record.mainTable;
    if (
      mainTableValue &&
      typeof mainTableValue === 'object' &&
      mainTableValue.name
    ) {
      tableName = mainTableValue.name;
    } else {
      let mainTableFk = isMongoDB
        ? mainTableValue
        : (record.mainTableId ?? mainTableValue?.id ?? mainTableValue?._id);
      if (!mainTableFk) return;
      if (isMongoDB) mainTableFk = this.normalizeMongoId(mainTableFk);
      const tableRow = isMongoDB
        ? await this.queryBuilderService
            .getMongoDb()
            .collection('enfyra_table')
            .findOne({ _id: mainTableFk })
        : await this.queryBuilderService
            .getKnex()('enfyra_table')
            .where({ id: mainTableFk })
            .first();
      tableName = tableRow?.name;
    }
    if (!tableName || !isCanonicalTableRoutePath(path, tableName)) return;

    this.logger.log(
      `[${path}] Creating default CRUD handlers for table "${tableName}"...`,
    );
    const routeId = DatabaseConfigService.getRecordId(record);
    if (!routeId) return;

    let methodIds: any[] = [];
    const raw = record.availableMethods;
    if (Array.isArray(raw) && raw.length > 0) {
      methodIds = raw
        .map((method: any) => {
          if (method instanceof ObjectId) return method;
          if (typeof method === 'object' && method !== null) {
            return method.id ?? method._id;
          }
          return method;
        })
        .filter(Boolean);
    } else {
      if (isMongoDB) {
        const junction = getSqlJunctionPhysicalNames({
          sourceTable: 'enfyra_route',
          propertyName: 'availableMethods',
          targetTable: 'enfyra_method',
        });
        const mongoService = this.queryBuilderService.getMongoDb();
        const routeIdObj = this.normalizeMongoId(routeId);
        const rows = await mongoService
          .collection(junction.junctionTableName)
          .find({ [junction.junctionSourceColumn]: routeIdObj })
          .toArray();
        methodIds = rows.map((r: any) => r[junction.junctionTargetColumn]);
      } else {
        const { junctionTable, sourceColumn, targetColumn } =
          await getSqlJunctionMetadata(this.queryBuilderService, {
            sourceTable: 'enfyra_route',
            propertyName: 'availableMethods',
            targetTable: 'enfyra_method',
          });
        const knex = this.queryBuilderService.getKnex();
        const rows = await knex(junctionTable)
          .select(targetColumn)
          .where({ [sourceColumn]: routeId });
        methodIds = rows.map((r: any) => r[targetColumn]);
      }
    }

    if (methodIds.length === 0) return;

    const available: string[] = isMongoDB
      ? (
          await this.queryBuilderService
            .getMongoDb()
            .collection('enfyra_method')
            .find({
              _id: {
                $in: methodIds.map((id: any) => this.normalizeMongoId(id)),
              },
            })
            .project({ name: 1 })
            .toArray()
        )
          .map((m: any) => m.name)
          .filter(Boolean)
      : (
          await this.queryBuilderService
            .getKnex()('enfyra_method')
            .select('name')
            .whereIn('id', methodIds)
        )
          .map((m: any) => m.name)
          .filter(Boolean);

    if (available.length === 0) return;

    for (const methodName of available) {
      const logic = DEFAULT_REST_HANDLER_LOGIC[methodName];
      if (!logic) continue;

      const methodRow = isMongoDB
        ? await this.queryBuilderService
            .getMongoDb()
            .collection('enfyra_method')
            .findOne({ name: methodName })
        : await this.queryBuilderService
            .getKnex()('enfyra_method')
            .where({ name: methodName })
            .first();
      if (!methodRow) {
        this.logger.warn(`[${path}] Method row not found: ${methodName}`);
        continue;
      }

      const methodKeyId = isMongoDB
        ? (methodRow._id ?? methodRow.id)
        : methodRow.id;
      if (methodKeyId == null) {
        this.logger.error(
          `[${path}] methodRow for "${methodName}" is missing id — refusing to seed handler with NULL methodId`,
        );
        continue;
      }

      let existing;
      if (isMongoDB) {
        const mongoService = this.queryBuilderService.getMongoDb();
        const routeIdObj = this.normalizeMongoId(routeId);
        const methodIdObj = this.normalizeMongoId(methodKeyId);
        existing = await mongoService
          .collection('enfyra_route_handler')
          .findOne({
            route: routeIdObj,
            method: methodIdObj,
          });
      } else {
        existing = await this.queryBuilderService
          .getKnex()('enfyra_route_handler')
          .where({ routeId, methodId: methodKeyId })
          .first();
      }

      if (existing) {
        continue;
      }

      let data: Record<string, any>;
      if (isMongoDB) {
        data = {
          route: this.normalizeMongoId(routeId),
          method: this.normalizeMongoId(methodKeyId),
          sourceCode: logic,
          scriptLanguage: 'typescript',
          compiledCode: getCompiledDefaultHandlerLogic(methodName, logic),
          timeout: 30000,
        };
      } else {
        data = {
          routeId,
          methodId: methodKeyId,
          sourceCode: logic,
          scriptLanguage: 'typescript',
          compiledCode: getCompiledDefaultHandlerLogic(methodName, logic),
          timeout: 30000,
        };
      }

      if (isMongoDB) {
        const mongoService = this.queryBuilderService.getMongoDb();
        await mongoService.collection('enfyra_route_handler').insertOne(data);
      } else {
        await this.queryBuilderService.insertWithOptions({
          table: 'enfyra_route_handler',
          data,
        });
      }
      this.logger.log(`   Default ${methodName} handler → ${path}`);
    }
  }
  getUniqueIdentifier(record: any): object {
    return { path: record.path };
  }
  protected override getCompareFields(): string[] {
    return [
      'path',
      'isEnabled',
      'icon',
      'description',
      'isSystem',
      'maxUploadFileSize',
      'mainTable',
      'publicMethods',
      'skipRoleGuardMethods',
      'availableMethods',
    ];
  }
  protected override getRecordIdentifier(record: any): string {
    return `[Route] ${record.path}`;
  }
}
