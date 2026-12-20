import { QueryBuilderService } from '@enfyra/kernel';
import type { Knex } from 'knex';
import { normalizeMongoPrimaryKeyColumn } from '../../../../modules/table-management/utils/mongo-primary-key.util';
import { addColumnToTable } from '../../../knex/utils/migration/column-operations';
import { ensureSqlEnumTypes } from '../../../knex/utils/sql-enum.util';
import type { SchemaHealingSnapshot } from '../../types/schema-healing.types';
import {
  buildExpectedRelations,
  RELATION_DEFAULTS,
} from '../../utils/metadata-comparison.util';
import { SystemCoreTableResolver } from '../system-core-table-resolver.service';

export class SystemMetadataHealingService {
  private readonly queryBuilderService: QueryBuilderService;
  private readonly systemCoreTableResolver: SystemCoreTableResolver;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    systemCoreTableResolver: SystemCoreTableResolver;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.systemCoreTableResolver = deps.systemCoreTableResolver;
  }

  async repairSqlSystemPhysicalColumns(): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    if (!knex?.schema?.hasTable) return 0;
    const coreNames = await this.systemCoreTableResolver.getNames();
    if (!(await knex.schema.hasTable(coreNames.table))) return 0;
    if (!(await knex.schema.hasTable(coreNames.column))) return 0;

    const systemTables = await knex(coreNames.table)
      .where({ isSystem: true })
      .select('id', 'name');
    const tableIds = systemTables.map((t: any) => t?.id).filter(Boolean);
    const allColumns = tableIds.length
      ? await knex(coreNames.column).whereIn('tableId', tableIds).select('*')
      : [];
    const columnsByTableId = new Map<string, any[]>();
    for (const column of allColumns) {
      const key = String(column.tableId);
      const list = columnsByTableId.get(key) ?? [];
      list.push(column);
      columnsByTableId.set(key, list);
    }
    let repaired = 0;

    for (const tableDef of systemTables) {
      if (!tableDef?.id || !tableDef?.name) continue;
      if (!(await knex.schema.hasTable(tableDef.name))) continue;

      const columns = columnsByTableId.get(String(tableDef.id)) ?? [];
      for (const column of columns) {
        if (!column?.name || column.isPrimary) continue;
        if (await knex.schema.hasColumn(tableDef.name, column.name)) continue;
        await ensureSqlEnumTypes(
          knex,
          tableDef.name,
          [column],
          this.queryBuilderService.getDatabaseType(),
        );
        await knex.schema.alterTable(
          tableDef.name,
          (table: Knex.TableBuilder) => {
            addColumnToTable(
              table as any,
              column,
              this.queryBuilderService.getDatabaseType(),
              tableDef.name,
            );
          },
        );
        repaired++;
      }
    }

    return repaired;
  }

  async repairSqlSystemPhysicalColumnsFromSnapshot(
    snapshot: SchemaHealingSnapshot,
  ): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    if (!knex?.schema?.hasTable) return 0;

    let repaired = 0;

    for (const tableDef of Object.values(snapshot)) {
      const tableName = tableDef?.name;
      if (!tableDef?.isSystem || !tableName || !tableDef.columns?.length) {
        continue;
      }
      if (!(await knex.schema.hasTable(tableName))) continue;

      for (const column of tableDef.columns) {
        if (!column?.name || column.isPrimary) continue;
        if (await knex.schema.hasColumn(tableName, column.name)) continue;
        await ensureSqlEnumTypes(
          knex,
          tableName,
          [column],
          this.queryBuilderService.getDatabaseType(),
        );
        await knex.schema.alterTable(tableName, (table: Knex.TableBuilder) => {
          addColumnToTable(
            table as any,
            column,
            this.queryBuilderService.getDatabaseType(),
            tableName,
          );
        });
        repaired++;
      }
    }

    return repaired;
  }

  async repairSqlSystemColumnMetadataFromSnapshot(
    snapshot: Record<
      string,
      { name?: string; isSystem?: boolean; columns?: any[] }
    >,
  ): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    if (!knex?.schema?.hasTable) return 0;
    const coreNames = await this.systemCoreTableResolver.getNames();
    if (!(await knex.schema.hasTable(coreNames.table))) return 0;
    if (!(await knex.schema.hasTable(coreNames.column))) return 0;

    const [allTables, allColumns] = await Promise.all([
      knex(coreNames.table).select('id', 'name'),
      knex(coreNames.column).select('tableId', 'name'),
    ]);
    const tableByName = new Map<string, any>(
      allTables.map((t: any) => [t.name, t]),
    );
    const columnNamesByTableId = new Map<string, Set<string>>();
    for (const col of allColumns) {
      const key = String(col.tableId);
      const set = columnNamesByTableId.get(key) ?? new Set<string>();
      set.add(col.name);
      columnNamesByTableId.set(key, set);
    }

    let repaired = 0;
    const toInsert: any[] = [];
    for (const tableDef of Object.values(snapshot)) {
      const tableName = tableDef?.name;
      if (!tableDef?.isSystem || !tableName || !tableDef.columns?.length) {
        continue;
      }

      const tableRecord = tableByName.get(tableName);
      if (!tableRecord?.id) continue;

      const existingNames =
        columnNamesByTableId.get(String(tableRecord.id)) ?? new Set<string>();

      for (const column of tableDef.columns) {
        if (!column?.name || existingNames.has(column.name)) continue;
        toInsert.push({
          name: column.name,
          type: column.type,
          isPrimary: column.isPrimary || false,
          isGenerated: column.isGenerated || false,
          isNullable: column.isNullable ?? true,
          isSystem: column.isSystem || false,
          isUpdatable: column.isUpdatable ?? true,
          isPublished: column.isPublished ?? true,
          isEncrypted: column.isEncrypted ?? false,
          defaultValue: JSON.stringify(column.defaultValue ?? null),
          options: JSON.stringify(column.options || null),
          description: column.description,
          placeholder: column.placeholder,
          tableId: tableRecord.id,
        });
        existingNames.add(column.name);
        repaired++;
      }
    }
    for (let i = 0; i < toInsert.length; i += 200) {
      await knex(coreNames.column).insert(toInsert.slice(i, i + 200));
    }

    return repaired;
  }

  async repairMongoSystemColumnMetadataFromSnapshot(
    snapshot: Record<
      string,
      { name?: string; isSystem?: boolean; columns?: any[] }
    >,
  ): Promise<number> {
    const db = this.queryBuilderService.getMongoDb?.();
    if (!db) return 0;
    const coreNames = await this.systemCoreTableResolver.getNames();

    const tableCollection = db.collection(coreNames.table);
    const columnCollection = db.collection(coreNames.column);
    const [allTables, allColumns] = await Promise.all([
      tableCollection.find({}, { projection: { _id: 1, name: 1 } }).toArray(),
      columnCollection.find({}, { projection: { table: 1, name: 1 } }).toArray(),
    ]);
    const tableByName = new Map<string, any>(
      allTables.map((t: any) => [t.name, t]),
    );
    const columnNamesByTableId = new Map<string, Set<string>>();
    for (const col of allColumns) {
      const key = String(col.table);
      const set = columnNamesByTableId.get(key) ?? new Set<string>();
      set.add(col.name);
      columnNamesByTableId.set(key, set);
    }
    let repaired = 0;
    const toInsert: any[] = [];

    for (const tableDef of Object.values(snapshot)) {
      const tableName = tableDef?.name;
      if (!tableDef?.isSystem || !tableName || !tableDef.columns?.length) {
        continue;
      }

      const tableRecord = tableByName.get(tableName);
      if (!tableRecord?._id) continue;

      const existingNames =
        columnNamesByTableId.get(String(tableRecord._id)) ?? new Set<string>();

      for (const snapshotColumn of tableDef.columns) {
        const column = normalizeMongoPrimaryKeyColumn(snapshotColumn);
        if (!column?.name || existingNames.has(column.name)) continue;
        toInsert.push({
          name: column.name,
          type: column.type,
          isPrimary: column.isPrimary || false,
          isGenerated: column.isGenerated || false,
          isNullable: column.isNullable ?? true,
          isSystem: column.isSystem || false,
          isUpdatable: column.isUpdatable ?? true,
          isPublished: column.isPublished ?? true,
          isEncrypted: column.isEncrypted ?? false,
          defaultValue: column.defaultValue ?? null,
          options: column.options || null,
          description: column.description,
          placeholder: column.placeholder,
          table: tableRecord._id,
          createdAt: new Date(),
          updatedAt: new Date(),
        });
        existingNames.add(column.name);
        repaired++;
      }
    }
    if (toInsert.length > 0) {
      await columnCollection.insertMany(toInsert);
    }

    return repaired;
  }

  buildDisplayMetadataUpdate(
    current: Record<string, any>,
    target: Record<string, any>,
    fields: string[],
    defaults: Record<string, any> = {},
  ): Record<string, unknown> {
    const update: Record<string, unknown> = {};
    for (const field of fields) {
      const currentValue = current[field] ?? defaults[field] ?? null;
      const targetValue = target[field] ?? defaults[field] ?? null;
      if (currentValue !== targetValue) update[field] = targetValue;
    }
    return update;
  }

  async repairSqlSystemDisplayMetadataFromSnapshot(
    snapshot: Record<string, any>,
  ): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    if (!knex?.schema?.hasTable) return 0;
    const coreNames = await this.systemCoreTableResolver.getNames();
    if (!(await knex.schema.hasTable(coreNames.table))) return 0;
    if (!(await knex.schema.hasTable(coreNames.column))) return 0;
    if (!(await knex.schema.hasTable(coreNames.relation))) return 0;

    const expectedRelations = buildExpectedRelations(snapshot);
    const expectedByTable = new Map<string, Map<string, Record<string, any>>>();
    for (const [key, relation] of expectedRelations) {
      const dot = key.indexOf('.');
      const tableName = key.slice(0, dot);
      const propertyName = key.slice(dot + 1);
      if (!expectedByTable.has(tableName)) {
        expectedByTable.set(tableName, new Map());
      }
      expectedByTable.get(tableName)!.set(propertyName, relation);
    }

    const [allTables, allColumns, allRelations] = await Promise.all([
      knex(coreNames.table).select('id', 'name', 'description'),
      knex(coreNames.column).select('id', 'tableId', 'name', 'description', 'placeholder'),
      knex(coreNames.relation).select(
        'id',
        'sourceTableId',
        'propertyName',
        'description',
        'isSystem',
        'isUpdatable',
        'isPublished',
      ),
    ]);
    const tableByName = new Map<string, any>(allTables.map((t: any) => [t.name, t]));
    const columnsByTableId = new Map<string, Map<string, any>>();
    for (const column of allColumns) {
      const key = String(column.tableId);
      const map = columnsByTableId.get(key) ?? new Map<string, any>();
      map.set(column.name, column);
      columnsByTableId.set(key, map);
    }
    const relationsByTableId = new Map<string, Map<string, any>>();
    for (const relation of allRelations) {
      const key = String(relation.sourceTableId);
      const map = relationsByTableId.get(key) ?? new Map<string, any>();
      map.set(relation.propertyName, relation);
      relationsByTableId.set(key, map);
    }

    let repaired = 0;
    for (const tableDef of Object.values(snapshot)) {
      if (!tableDef?.isSystem || !tableDef?.name) continue;
      const tableRecord = tableByName.get(tableDef.name);
      if (!tableRecord?.id) continue;

      const tableUpdate = this.buildDisplayMetadataUpdate(
        tableRecord,
        tableDef,
        ['description'],
      );
      if (Object.keys(tableUpdate).length > 0) {
        await knex(coreNames.table)
          .where({ id: tableRecord.id })
          .update(tableUpdate);
        repaired++;
      }

      const columnsByName =
        columnsByTableId.get(String(tableRecord.id)) ?? new Map<string, any>();
      for (const targetColumn of tableDef.columns ?? []) {
        const currentColumn = columnsByName.get(targetColumn.name);
        if (!currentColumn?.id) continue;
        const columnUpdate = this.buildDisplayMetadataUpdate(
          currentColumn,
          targetColumn,
          ['description', 'placeholder'],
        );
        if (Object.keys(columnUpdate).length === 0) continue;
        await knex(coreNames.column)
          .where({ id: currentColumn.id })
          .update(columnUpdate);
        repaired++;
      }

      const relationsByProperty =
        relationsByTableId.get(String(tableRecord.id)) ?? new Map<string, any>();
      const tableExpectedRelations = expectedByTable.get(tableDef.name);
      if (!tableExpectedRelations) continue;
      for (const [propertyName, targetRelation] of tableExpectedRelations) {
        const currentRelation = relationsByProperty.get(propertyName);
        if (!currentRelation?.id) continue;
        const relationUpdate = this.buildDisplayMetadataUpdate(
          currentRelation,
          targetRelation,
          ['description', 'isSystem', 'isUpdatable', 'isPublished'],
          RELATION_DEFAULTS,
        );
        if (Object.keys(relationUpdate).length === 0) continue;
        await knex(coreNames.relation)
          .where({ id: currentRelation.id })
          .update(relationUpdate);
        repaired++;
      }
    }
    return repaired;
  }

  async repairMongoSystemDisplayMetadataFromSnapshot(
    snapshot: Record<string, any>,
  ): Promise<number> {
    const db = this.queryBuilderService.getMongoDb?.();
    if (!db) return 0;
    const coreNames = await this.systemCoreTableResolver.getNames();
    const tableCollection = db.collection(coreNames.table);
    const columnCollection = db.collection(coreNames.column);
    const relationCollection = db.collection(coreNames.relation);

    const expectedRelations = buildExpectedRelations(snapshot);
    const expectedByTable = new Map<string, Map<string, Record<string, any>>>();
    for (const [key, relation] of expectedRelations) {
      const dot = key.indexOf('.');
      const tableName = key.slice(0, dot);
      const propertyName = key.slice(dot + 1);
      if (!expectedByTable.has(tableName)) {
        expectedByTable.set(tableName, new Map());
      }
      expectedByTable.get(tableName)!.set(propertyName, relation);
    }

    const [allTables, allColumns, allRelations] = await Promise.all([
      tableCollection.find({}, { projection: { _id: 1, name: 1, description: 1 } }).toArray(),
      columnCollection.find({}, { projection: { _id: 1, table: 1, name: 1, description: 1, placeholder: 1 } }).toArray(),
      relationCollection.find({}, { projection: { _id: 1, sourceTable: 1, propertyName: 1, description: 1, isSystem: 1, isUpdatable: 1, isPublished: 1 } }).toArray(),
    ]);
    const tableByName = new Map<string, any>(allTables.map((t: any) => [t.name, t]));
    const columnsByTableId = new Map<string, Map<string, any>>();
    for (const column of allColumns) {
      const key = String(column.table);
      const map = columnsByTableId.get(key) ?? new Map<string, any>();
      map.set(column.name, column);
      columnsByTableId.set(key, map);
    }
    const relationsByTableId = new Map<string, Map<string, any>>();
    for (const relation of allRelations) {
      const key = String(relation.sourceTable);
      const map = relationsByTableId.get(key) ?? new Map<string, any>();
      map.set(relation.propertyName, relation);
      relationsByTableId.set(key, map);
    }

    let repaired = 0;
    for (const tableDef of Object.values(snapshot)) {
      if (!tableDef?.isSystem || !tableDef?.name) continue;
      const tableRecord = tableByName.get(tableDef.name);
      if (!tableRecord?._id) continue;

      const tableUpdate = this.buildDisplayMetadataUpdate(
        tableRecord,
        tableDef,
        ['description'],
      );
      if (Object.keys(tableUpdate).length > 0) {
        await tableCollection.updateOne(
          { _id: tableRecord._id },
          { $set: tableUpdate },
        );
        repaired++;
      }

      const columnsByName =
        columnsByTableId.get(String(tableRecord._id)) ?? new Map<string, any>();
      for (const targetColumn of tableDef.columns ?? []) {
        const currentColumn = columnsByName.get(targetColumn.name);
        if (!currentColumn?._id) continue;
        const columnUpdate = this.buildDisplayMetadataUpdate(
          currentColumn,
          targetColumn,
          ['description', 'placeholder'],
        );
        if (Object.keys(columnUpdate).length === 0) continue;
        await columnCollection.updateOne(
          { _id: currentColumn._id },
          { $set: columnUpdate },
        );
        repaired++;
      }

      const relationsByProperty =
        relationsByTableId.get(String(tableRecord._id)) ?? new Map<string, any>();
      const tableExpectedRelations = expectedByTable.get(tableDef.name);
      if (!tableExpectedRelations) continue;
      for (const [propertyName, targetRelation] of tableExpectedRelations) {
        const currentRelation = relationsByProperty.get(propertyName);
        if (!currentRelation?._id) continue;
        const relationUpdate = this.buildDisplayMetadataUpdate(
          currentRelation,
          targetRelation,
          ['description', 'isSystem', 'isUpdatable', 'isPublished'],
          RELATION_DEFAULTS,
        );
        if (Object.keys(relationUpdate).length === 0) continue;
        await relationCollection.updateOne(
          { _id: currentRelation._id },
          { $set: relationUpdate },
        );
        repaired++;
      }
    }
    return repaired;
  }
}
