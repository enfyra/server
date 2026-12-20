import {
  QueryBuilderService,
  getForeignKeyColumnName,
  getShortFkConstraintName,
} from '@enfyra/kernel';
import type { Knex } from 'knex';
import { MetadataCacheService } from '../../../cache';
import {
  buildSqlJunctionTableContract,
  resolveSqlRelationOnDelete,
} from '../../../knex/utils/sql-physical-schema-contract';
import { generateDropForeignKeySQL } from '../../../knex/utils/migration/sql-dialect';
import { findPgForeignKeyConstraintName } from '../../../knex/utils/pg-catalog-introspection.util';
import { runWithOptionalPgSavepoint } from '../../../knex/utils/pg-savepoint.util';
import { hasSqlValuesOutsideEnumOptions } from '../../../knex/utils/sql-enum.util';
import {
  getCurrentDatabaseSchema,
  loadAllCurrentDatabaseSchemas,
} from '../../../knex/utils/provision/schema-comparison';
import { applySqlColumnModifications } from '../../../../shared/utils/provision-schema-migration';
import type { ColumnModifyDef } from '../../../../shared/types/schema-migration.types';
import { normalizeEnumOptionsValue } from '../../../../shared/utils/json-field-normalizer.util';
import {
  POSTGRES_TEMPORAL_PHYSICAL_TYPE,
  postgresTemporalUsingExpression,
} from '../../../knex/utils/provision/postgres-temporal.util';
import type { SchemaHealingSnapshot } from '../../types/schema-healing.types';
import { diffJunctionMetadata } from '../../utils/schema-healing-junction.util';
import { getSqlJunctionPhysicalNames } from '../../../../modules/table-management/utils/sql-junction-naming.util';
import { SystemCoreTableResolver } from '../system-core-table-resolver.service';
import { SqlJunctionHealingService } from './sql-junction-healing.service';

export class SqlSchemaHealingService {
  private readonly queryBuilderService: QueryBuilderService;
  private readonly metadataCacheService: MetadataCacheService;
  private readonly systemCoreTableResolver: SystemCoreTableResolver;
  private readonly log: (message: string) => void;
  private readonly warn: (message: string) => void;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    metadataCacheService: MetadataCacheService;
    systemCoreTableResolver: SystemCoreTableResolver;
    log: (message: string) => void;
    warn: (message: string) => void;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.metadataCacheService = deps.metadataCacheService;
    this.systemCoreTableResolver = deps.systemCoreTableResolver;
    this.log = deps.log;
    this.warn = deps.warn;
  }

  async repairSqlMetadataEnumColumns(): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    const coreNames = await this.systemCoreTableResolver.getNames();
    const catalog = await loadAllCurrentDatabaseSchemas(knex);
    const hasTable = async (tableName: string) =>
      catalog ? catalog.tables.has(tableName) : knex.schema.hasTable(tableName);
    const hasColumn = async (tableName: string, columnName: string) =>
      catalog
        ? (catalog.allColumnNames.get(tableName)?.has(columnName) ?? false)
        : knex.schema.hasColumn(tableName, columnName);

    if (!(await hasTable(coreNames.table))) return 0;
    if (!(await hasTable(coreNames.column))) return 0;

    const enumColumns = await knex(`${coreNames.column} as column_def`)
      .join(
        `${coreNames.table} as table_def`,
        'table_def.id',
        'column_def.tableId',
      )
      .where('column_def.type', 'enum')
      .select({
        tableName: 'table_def.name',
        columnName: 'column_def.name',
        options: 'column_def.options',
        isNullable: 'column_def.isNullable',
        defaultValue: 'column_def.defaultValue',
      });
    const repairs: Array<{
      tableName: string;
      modification: ColumnModifyDef;
    }> = [];

    for (const metadata of enumColumns) {
      const tableName = String(metadata.tableName ?? '');
      const columnName = String(metadata.columnName ?? '');
      const options = normalizeEnumOptionsValue(metadata.options);
      if (
        tableName &&
        columnName &&
        (!Array.isArray(options) ||
          options.length === 0 ||
          options.some((option) => typeof option !== 'string') ||
          new Set(options).size !== options.length)
      ) {
        this.warn(
          `${tableName}.${columnName} enum healing skipped: metadata options are missing or invalid`,
        );
        continue;
      }
      if (
        !tableName ||
        !columnName ||
        !Array.isArray(options) ||
        !(await hasTable(tableName)) ||
        !(await hasColumn(tableName, columnName))
      ) {
        continue;
      }

      const current =
        catalog?.schemas.get(tableName) ??
        (await getCurrentDatabaseSchema(knex, tableName));
      const physical = current.columns.find(
        (column) => column.name === columnName,
      );
      if (!physical) continue;
      if (
        physical.type === 'enum' &&
        JSON.stringify(physical.enumValues ?? []) === JSON.stringify(options)
      ) {
        continue;
      }

      if (
        await hasSqlValuesOutsideEnumOptions(
          knex,
          tableName,
          columnName,
          options,
        )
      ) {
        throw new Error(
          `Cannot heal ${tableName}.${columnName} enum: unsupported persisted values`,
        );
      }

      repairs.push({
        tableName,
        modification: {
          from: {
            name: columnName,
            type: physical.type,
            options: physical.enumValues ?? null,
            isNullable: physical.isNullable,
            defaultValue: physical.defaultValue,
          },
          to: {
            name: columnName,
            type: 'enum',
            options,
            isNullable: this.toBoolean(metadata.isNullable),
            defaultValue: this.parseStoredJson(metadata.defaultValue),
          },
        },
      });
    }

    for (const repair of repairs) {
      await applySqlColumnModifications(
        knex,
        repair.tableName,
        [repair.modification],
        String(knex.client.config.client),
      );
    }

    return repairs.length;
  }

  /**
   * Carries every metadata-declared `simple-json` column onto the engine's
   * large-text storage. Enfyra has one JSON storage shape per SQL backend:
   * `LONGTEXT` on MySQL, where a `TEXT` column silently caps a payload at 64 KiB,
   * and `TEXT` on PostgreSQL, where a legacy native `json`/`jsonb` column is not
   * part of the contract. MongoDB stores native JSON and never reaches this path.
   * The scan reads metadata rather than the snapshot so user-created tables are
   * carried forward too, and it is idempotent because a column already at the
   * target type is skipped.
   */
  async repairSqlJsonColumns(): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    if (!knex?.schema?.hasTable) return 0;
    const dbType = this.queryBuilderService.getDatabaseType?.();
    if (dbType !== 'mysql' && dbType !== 'postgres') return 0;
    const targetType = dbType === 'mysql' ? 'longtext' : 'text';

    const catalog = await loadAllCurrentDatabaseSchemas(knex);
    const hasTable = async (tableName: string) =>
      catalog ? catalog.tables.has(tableName) : knex.schema.hasTable(tableName);
    const hasColumn = async (tableName: string, columnName: string) =>
      catalog
        ? (catalog.allColumnNames.get(tableName)?.has(columnName) ?? false)
        : knex.schema.hasColumn(tableName, columnName);

    const coreNames = await this.systemCoreTableResolver.getNames();
    if (!(await hasTable(coreNames.table))) return 0;
    if (!(await hasTable(coreNames.column))) return 0;

    const jsonColumns = await knex(`${coreNames.column} as column_def`)
      .join(
        `${coreNames.table} as table_def`,
        'table_def.id',
        'column_def.tableId',
      )
      .where('column_def.type', 'simple-json')
      .select({
        tableName: 'table_def.name',
        columnName: 'column_def.name',
      });
    const isMariaDb =
      dbType === 'mysql' &&
      jsonColumns.length > 0 &&
      /mariadb/i.test(
        String(
          (await knex.raw('SELECT VERSION() AS version'))[0]?.[0]?.version ??
            '',
        ),
      );
    const mariaDbCheckClauses = new Map<string, string[]>();
    if (isMariaDb) {
      const checks = await knex.raw(
        `SELECT TABLE_NAME AS tableName, CONSTRAINT_NAME AS columnName, CHECK_CLAUSE AS clause
         FROM information_schema.CHECK_CONSTRAINTS
         WHERE CONSTRAINT_SCHEMA = DATABASE() AND UPPER(LEVEL) = 'COLUMN'`,
      );
      for (const check of checks[0] ?? []) {
        const key = `${check.tableName}\0${check.columnName}`;
        let list = mariaDbCheckClauses.get(key);
        if (!list) {
          list = [];
          mariaDbCheckClauses.set(key, list);
        }
        list.push(String(check.clause ?? '').replace(/\s+/g, '').toLowerCase());
      }
    }
    const repairs: Array<{ tableName: string; modification: ColumnModifyDef }> =
      [];

    for (const metadata of jsonColumns) {
      const tableName = String(metadata.tableName ?? '');
      const columnName = String(metadata.columnName ?? '');
      if (!tableName || !columnName) continue;
      if (!(await hasTable(tableName))) continue;
      if (!(await hasColumn(tableName, columnName))) continue;

      const current =
        catalog?.schemas.get(tableName) ??
        (await getCurrentDatabaseSchema(knex, tableName));
      const physical = current.columns.find(
        (column) => column.name === columnName,
      );
      if (!physical) continue;
      if (String(physical.type ?? '').toLowerCase() === targetType) {
        if (!isMariaDb) continue;
        const jsonCheck = `json_valid(\`${columnName.replaceAll('`', '``')}\`)`.toLowerCase();
        const clauses = mariaDbCheckClauses.get(`${tableName}\0${columnName}`) ?? [];
        if (!clauses.some((clause) => clause === jsonCheck)) continue;
      }

      repairs.push({
        tableName,
        modification: {
          from: {
            name: columnName,
            type: physical.type,
            isNullable: physical.isNullable,
            defaultValue: physical.defaultValue,
          },
          to: { name: columnName, type: 'simple-json' },
        },
      });
    }

    for (const repair of repairs) {
      await applySqlColumnModifications(
        knex,
        repair.tableName,
        [repair.modification],
        String(knex.client.config.client),
      );
    }

    return repairs.length;
  }

  /**
   * Carries every temporal column onto its engine's zone-aware physical target.
   *
   * A logical temporal column is an instant, but a physical column can lose that:
   * PostgreSQL `timestamp` drops the zone and a MySQL `DATE` drops the time. Either
   * way the same moment then compares differently depending on how a client spells
   * its offset, or collapses to midnight. Earlier DDL emitted those shapes, so an
   * existing database has to be carried forward once; both conversions name UTC
   * explicitly because that is the zone the write path anchored the stored value to.
   *
   * The scan reads the catalog so it reaches the implicit `createdAt`/`updatedAt`
   * columns that no declaration carries, then narrows to the tables Enfyra manages:
   * the bootstrap tables plus everything registered in table metadata. A table that
   * Enfyra never created is left alone, because its column types are the owner's
   * contract rather than ours.
   */
  async repairSqlTemporalColumns(
    snapshot: SchemaHealingSnapshot,
  ): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    if (!knex?.schema?.hasTable) return 0;
    const dbType = this.queryBuilderService.getDatabaseType?.() || 'postgres';
    if (dbType !== 'postgres' && dbType !== 'mysql') return 0;

    const managedTables = await this.collectManagedTableNames(snapshot);
    if (managedTables.size === 0) return 0;
    const coreNames = await this.systemCoreTableResolver.getNames();
    const columns = await knex(`${coreNames.column} as c`)
      .join(`${coreNames.table} as t`, 't.id', 'c.tableId')
      .where('c.type', 'datetime')
      .select({ tableName: 't.name', columnName: 'c.name' });
    const datetimeColumns = new Set<string>(
      columns.map((column: any) => `${column.tableName}\0${column.columnName}`),
    );
    for (const tableName of managedTables) {
      datetimeColumns.add(`${tableName}\0createdAt`);
      datetimeColumns.add(`${tableName}\0updatedAt`);
    }

    return dbType === 'postgres'
      ? this.repairPostgresTemporalColumns(datetimeColumns)
      : this.repairMySqlTemporalColumns(datetimeColumns);
  }

  private async collectManagedTableNames(
    snapshot: SchemaHealingSnapshot,
  ): Promise<Set<string>> {
    const names = new Set<string>();
    for (const tableDef of Object.values(snapshot)) {
      if (tableDef?.name) names.add(String(tableDef.name));
    }

    const knex = this.queryBuilderService.getKnex();
    const coreNames = await this.systemCoreTableResolver.getNames();
    if (await knex.schema.hasTable(coreNames.table)) {
      const rows = await knex(coreNames.table).select({ name: 'name' });
      for (const row of rows) {
        if (row?.name) names.add(String(row.name));
      }
    }

    return names;
  }

  private async repairPostgresTemporalColumns(
    datetimeColumns: Set<string>,
  ): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    const columns = await knex.raw(`
      SELECT table_name AS "tableName",
             column_name AS "columnName",
             data_type AS "dataType",
             udt_name AS "udtName"
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND data_type IN ('timestamp without time zone', 'date')
      ORDER BY table_name, ordinal_position
    `);

    let repaired = 0;
    for (const row of columns.rows ?? []) {
      const tableName = String(row.tableName ?? '');
      const columnName = String(row.columnName ?? '');
      if (!tableName || !columnName) continue;
      if (!datetimeColumns.has(`${tableName}\0${columnName}`)) continue;

      const reference = `"${columnName}"`;
      const using = postgresTemporalUsingExpression(
        reference,
        row.udtName ?? row.dataType,
      );
      // A bare reference means the column already satisfies the contract, so a
      // repeated pass stays a no-op instead of rewriting the table again.
      if (using === reference) continue;

      await knex.raw(
        `ALTER TABLE "${tableName}" ALTER COLUMN "${columnName}" TYPE ${POSTGRES_TEMPORAL_PHYSICAL_TYPE} USING ${using}`,
      );
      this.log(
        `Promoted ${tableName}.${columnName} to ${POSTGRES_TEMPORAL_PHYSICAL_TYPE} for zone-aware temporal storage`,
      );
      repaired++;
    }

    return repaired;
  }

  private async repairMySqlTemporalColumns(
    datetimeColumns: Set<string>,
  ): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    const columns = await knex.raw(`
      SELECT TABLE_NAME AS tableName,
             COLUMN_NAME AS columnName,
             DATA_TYPE AS dataType,
             DATETIME_PRECISION AS datetimePrecision,
             IS_NULLABLE AS isNullable,
             COLUMN_DEFAULT AS columnDefault,
             EXTRA AS extra,
             COLUMN_COMMENT AS columnComment
      FROM INFORMATION_SCHEMA.COLUMNS
      WHERE TABLE_SCHEMA = DATABASE()
        AND (DATA_TYPE IN ('date', 'timestamp')
             OR (DATA_TYPE = 'datetime' AND DATETIME_PRECISION < 3))
      ORDER BY TABLE_NAME, ORDINAL_POSITION
    `);

    let repaired = 0;
    for (const row of columns[0] ?? []) {
      const tableName = String(row.tableName ?? '');
      const columnName = String(row.columnName ?? '');
      if (!tableName || !columnName) continue;
      if (!datetimeColumns.has(`${tableName}\0${columnName}`)) continue;

      const nullable =
        String(row.isNullable).toUpperCase() === 'NO' ? 'NOT NULL' : 'NULL';
      const sourcePrecision = Number(row.datetimePrecision ?? 0);
      if (
        !Number.isInteger(sourcePrecision) ||
        sourcePrecision < 0 ||
        sourcePrecision > 6
      ) {
        throw new Error(
          `Invalid temporal precision for ${tableName}.${columnName}`,
        );
      }
      const precision = Math.max(3, sourcePrecision);
      const defaultClause = this.buildMySqlTemporalDefaultClause(
        row,
        precision,
      );
      const extra = String(row.extra ?? '');
      const update = extra.match(
        /\bon update\s+(?:current_timestamp|now|localtime|localtimestamp)(?:\(\d*\))?/i,
      );
      if (/\bon update\b/i.test(extra) && !update) {
        throw new Error(
          `Unsupported temporal update expression for ${tableName}.${columnName}`,
        );
      }
      const extraClause = update
        ? ` ON UPDATE CURRENT_TIMESTAMP(${precision})`
        : '';
      const comment = row.columnComment
        ? ` COMMENT '${String(row.columnComment).replace(/'/g, "''")}'`
        : '';
      await knex.raw(
        `ALTER TABLE ?? MODIFY COLUMN ?? DATETIME(${precision}) ${nullable}${defaultClause}${extraClause}${comment}`,
        [tableName, columnName],
      );
      this.log(
        `Promoted ${tableName}.${columnName} to DATETIME for zone-aware temporal storage`,
      );
      repaired++;
    }

    return repaired;
  }

  private buildMySqlTemporalDefaultClause(row: any, precision: number): string {
    if (row.columnDefault === null || row.columnDefault === undefined) {
      return '';
    }
    const raw = String(row.columnDefault).trim();
    if (raw.toUpperCase() === 'NULL') return '';
    // `CURRENT_TIMESTAMP` and its synonyms are expressions, not string literals.
    if (
      /^(?:CURRENT_TIMESTAMP|NOW|LOCALTIME|LOCALTIMESTAMP)(?:\(\d*\))?$/i.test(
        raw,
      )
    ) {
      return ` DEFAULT CURRENT_TIMESTAMP(${precision})`;
    }
    const value =
      raw.startsWith("'") && raw.endsWith("'")
        ? raw.slice(1, -1).replace(/''/g, "'")
        : raw;
    return ` DEFAULT '${value.replace(/'/g, "''")}'`;
  }

  private parseStoredJson(value: unknown): unknown {
    if (typeof value !== 'string') return value;
    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }

  private toBoolean(value: unknown): boolean {
    return value === true || value === 1 || value === '1';
  }

  async repairSqlRelationPhysicalMappings(): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    const coreNames = await this.systemCoreTableResolver.getNames();
    const rows = await knex(`${coreNames.relation} as r`)
      .leftJoin(
        `${coreNames.table} as sourceTable`,
        'r.sourceTableId',
        'sourceTable.id',
      )
      .select('r.*', 'sourceTable.name as sourceTableName');
    let repaired = 0;

    for (const rel of rows) {
      if (!this.isSqlOwningRelation(rel)) continue;

      const foreignKeyColumn =
        rel.foreignKeyColumn || getForeignKeyColumnName(rel.propertyName);
      const referencedColumn = rel.referencedColumn || 'id';
      const constraintName =
        rel.constraintName ||
        (await this.findSqlForeignKeyConstraintName(
          knex,
          rel.sourceTableName,
          foreignKeyColumn,
        )) ||
        getShortFkConstraintName(rel.sourceTableName, foreignKeyColumn, 'src');
      const updateData: any = {};

      if (!rel.foreignKeyColumn) updateData.foreignKeyColumn = foreignKeyColumn;
      if (!rel.referencedColumn) updateData.referencedColumn = referencedColumn;
      if (!rel.constraintName) updateData.constraintName = constraintName;
      if (Object.keys(updateData).length === 0) continue;

      await knex(coreNames.relation).where({ id: rel.id }).update(updateData);
      repaired++;
    }

    return repaired;
  }

  async healSqlJunctionContracts(): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    const coreNames = await this.systemCoreTableResolver.getNames();
    const rows = await knex(`${coreNames.relation} as r`)
      .leftJoin(
        `${coreNames.table} as sourceTable`,
        'r.sourceTableId',
        'sourceTable.id',
      )
      .leftJoin(
        `${coreNames.table} as targetTable`,
        'r.targetTableId',
        'targetTable.id',
      )
      .select(
        'r.*',
        'sourceTable.name as sourceTableName',
        'targetTable.name as targetTableName',
      );
    const byMappedById = new Map<string, any[]>();
    for (const rel of rows) {
      if (!rel.mappedById) continue;
      const key = String(rel.mappedById);
      const list = byMappedById.get(key) || [];
      list.push(rel);
      byMappedById.set(key, list);
    }

    let repaired = 0;
    for (const rel of rows) {
      if (rel.type !== 'many-to-many' || rel.mappedById) continue;
      if (!rel.sourceTableName || !rel.targetTableName || !rel.propertyName) {
        continue;
      }

      const target = getSqlJunctionPhysicalNames({
        sourceTable: rel.sourceTableName,
        propertyName: rel.propertyName,
        targetTable: rel.targetTableName,
      });
      await new SqlJunctionHealingService(this.queryBuilderService).converge(
        {
          ...target,
          sourceTable: rel.sourceTableName,
          targetTable: rel.targetTableName,
          propertyName: rel.propertyName,
          previousTableName: rel.junctionTableName,
          previousSourceColumn: rel.junctionSourceColumn,
          previousTargetColumn: rel.junctionTargetColumn,
        },
        () =>
          this.ensureSqlJunctionPhysicalTable(knex, {
            sourceTable: rel.sourceTableName,
            targetTable: rel.targetTableName,
            sourcePropertyName: rel.propertyName,
            ...target,
          }),
      );

      const owningUpdate = diffJunctionMetadata(rel, target);
      if (Object.keys(owningUpdate).length > 0) {
        await knex(coreNames.relation)
          .where({ id: rel.id })
          .update(owningUpdate);
        repaired++;
      }

      for (const inverseRel of byMappedById.get(String(rel.id)) || []) {
        const inverseStandard = {
          junctionTableName: target.junctionTableName,
          junctionSourceColumn: target.junctionTargetColumn,
          junctionTargetColumn: target.junctionSourceColumn,
        };
        const inverseUpdate = diffJunctionMetadata(inverseRel, inverseStandard);
        if (Object.keys(inverseUpdate).length === 0) continue;
        await knex(coreNames.relation)
          .where({ id: inverseRel.id })
          .update(inverseUpdate);
        repaired++;
      }
    }

    return repaired;
  }

  private async ensureSqlJunctionPhysicalTable(
    knex: Knex,
    input: {
      sourceTable: string;
      targetTable: string;
      sourcePropertyName: string;
      junctionTableName: string;
      junctionSourceColumn: string;
      junctionTargetColumn: string;
    },
  ): Promise<void> {
    if (await knex.schema.hasTable(input.junctionTableName)) return;

    const sourceExists = await knex.schema.hasTable(input.sourceTable);
    const targetExists = await knex.schema.hasTable(input.targetTable);
    if (!sourceExists || !targetExists) return;

    const junction = buildSqlJunctionTableContract({
      tableName: input.junctionTableName,
      sourceTable: input.sourceTable,
      targetTable: input.targetTable,
      sourceColumn: input.junctionSourceColumn,
      targetColumn: input.junctionTargetColumn,
      sourcePropertyName: input.sourcePropertyName,
    });
    const sourcePkType = await this.getSqlPrimaryKeyType(input.sourceTable);
    const targetPkType = await this.getSqlPrimaryKeyType(input.targetTable);
    const dbType = this.queryBuilderService.getDatabaseType?.() || 'postgres';

    await knex.schema.createTable(junction.tableName, (table) => {
      this.addSqlJunctionColumn(
        table,
        junction.sourceColumn,
        sourcePkType,
        dbType,
      ).notNullable();
      this.addSqlJunctionColumn(
        table,
        junction.targetColumn,
        targetPkType,
        dbType,
      ).notNullable();
      table.primary(
        [junction.sourceColumn, junction.targetColumn],
        junction.primaryKeyName,
      );
      table
        .foreign(junction.sourceColumn)
        .references('id')
        .inTable(junction.sourceTable)
        .onDelete(junction.onDelete)
        .onUpdate(junction.onUpdate)
        .withKeyName(junction.sourceForeignKeyName);
      table
        .foreign(junction.targetColumn)
        .references('id')
        .inTable(junction.targetTable)
        .onDelete(junction.onDelete)
        .onUpdate(junction.onUpdate)
        .withKeyName(junction.targetForeignKeyName);
      table.index([junction.sourceColumn], junction.sourceIndexName);
      table.index([junction.targetColumn], junction.targetIndexName);
      table.index(
        [junction.targetColumn, junction.sourceColumn],
        junction.reverseIndexName,
      );
    });
    this.log(`Created missing junction table '${junction.tableName}'`);
  }

  private addSqlJunctionColumn(
    table: Knex.CreateTableBuilder,
    columnName: string,
    pkType: 'uuid' | 'varchar' | 'integer',
    dbType: string,
  ): Knex.ColumnBuilder {
    if (pkType === 'uuid') {
      return table.uuid(columnName);
    }
    if (pkType === 'varchar') {
      return table.string(columnName, 255);
    }
    return dbType === 'mysql'
      ? table.integer(columnName).unsigned()
      : table.integer(columnName);
  }

  async getSqlPrimaryKeyType(
    tableName: string,
  ): Promise<'uuid' | 'varchar' | 'integer'> {
    const table =
      await this.metadataCacheService.lookupTableByName?.(tableName);
    const primaryColumn = table?.columns?.find(
      (column: any) => column.isPrimary,
    );
    const type = String(primaryColumn?.type || '').toLowerCase();
    if (type === 'uuid' || type === 'uuidv4' || type.includes('uuid')) {
      return 'uuid';
    }
    if (type === 'varchar' || type === 'string' || type === 'char') {
      return 'varchar';
    }
    const physicalType = await this.getPhysicalSqlPrimaryKeyType(tableName);
    if (physicalType) {
      return physicalType;
    }
    return 'integer';
  }

  private async getPhysicalSqlPrimaryKeyType(
    tableName: string,
  ): Promise<'uuid' | 'varchar' | 'integer' | null> {
    const knex = this.queryBuilderService.getKnex?.();
    if (!knex) return null;
    const dbType = this.queryBuilderService.getDatabaseType?.() || 'postgres';
    try {
      if (dbType === 'mysql') {
        const result = await knex.raw(
          `
          SELECT DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH
          FROM INFORMATION_SCHEMA.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE()
            AND TABLE_NAME = ?
            AND COLUMN_NAME = 'id'
        `,
          [tableName],
        );
        const row = result?.[0]?.[0];
        return this.normalizePhysicalSqlPrimaryKeyType({
          dataType: row?.DATA_TYPE,
          columnType: row?.COLUMN_TYPE,
          maxLength: row?.CHARACTER_MAXIMUM_LENGTH,
        });
      }
      if (dbType === 'postgres') {
        const result = await runWithOptionalPgSavepoint<{ rows?: any[] }>(
          knex,
          () =>
            knex.raw(
              `
          SELECT data_type, udt_name, character_maximum_length
          FROM information_schema.columns
          WHERE table_schema = current_schema()
            AND table_name = ?
            AND column_name = 'id'
        `,
              [tableName],
            ),
        );
        const row = result?.rows?.[0];
        return this.normalizePhysicalSqlPrimaryKeyType({
          dataType: row?.data_type,
          udtName: row?.udt_name,
          maxLength: row?.character_maximum_length,
        });
      }
    } catch (error: any) {
      this.warn(
        `Could not inspect primary key type for ${tableName}: ${error?.message || error}`,
      );
    }
    return null;
  }

  private normalizePhysicalSqlPrimaryKeyType(input: {
    dataType?: string | null;
    columnType?: string | null;
    udtName?: string | null;
    maxLength?: number | string | null;
  }): 'uuid' | 'varchar' | 'integer' | null {
    const dataType = String(input.dataType || '').toLowerCase();
    const columnType = String(input.columnType || '').toLowerCase();
    const udtName = String(input.udtName || '').toLowerCase();
    const maxLength =
      input.maxLength === undefined || input.maxLength === null
        ? null
        : Number(input.maxLength);
    if (dataType === 'uuid' || udtName === 'uuid') {
      return 'uuid';
    }
    if (
      (dataType === 'char' ||
        dataType === 'character' ||
        dataType === 'varchar' ||
        dataType === 'character varying') &&
      (maxLength === 36 || columnType.includes('(36)'))
    ) {
      return 'uuid';
    }
    if (
      dataType === 'char' ||
      dataType === 'character' ||
      dataType === 'varchar' ||
      dataType === 'character varying' ||
      dataType === 'text'
    ) {
      return 'varchar';
    }
    if (
      dataType === 'int' ||
      dataType === 'integer' ||
      dataType === 'bigint' ||
      dataType === 'smallint' ||
      dataType === 'mediumint'
    ) {
      return 'integer';
    }
    return null;
  }

  private isSqlOwningRelation(rel: any): boolean {
    return (
      rel.type === 'many-to-one' ||
      (rel.type === 'one-to-one' && !rel.mappedById)
    );
  }

  async repairSqlDuplicateForeignKeys(): Promise<number> {
    const knex = this.queryBuilderService.getKnex();
    const dbType = this.queryBuilderService.getDatabaseType();
    if (
      !knex ||
      typeof knex.raw !== 'function' ||
      (dbType !== 'postgres' && dbType !== 'mysql')
    ) {
      return 0;
    }

    type FkRow = {
      tableName: string;
      constraintName: string;
      columnName: string;
      targetTable: string;
      targetColumn: string;
      onDelete?: string | null;
    };

    let candidates: FkRow[] = [];
    if (dbType === 'postgres') {
      const result = await knex.raw(
        `SELECT cls.relname AS "tableName",
                con.conname AS "constraintName",
                a.attname AS "columnName",
                ref_cls.relname AS "targetTable",
                ref_a.attname AS "targetColumn",
                CASE con.confdeltype
                  WHEN 'a' THEN 'NO ACTION'
                  WHEN 'r' THEN 'RESTRICT'
                  WHEN 'c' THEN 'CASCADE'
                  WHEN 'n' THEN 'SET NULL'
                  WHEN 'd' THEN 'SET DEFAULT'
                END AS "onDelete"
         FROM pg_constraint con
         JOIN pg_class cls ON cls.oid = con.conrelid
         JOIN pg_namespace nsp ON nsp.oid = cls.relnamespace
         JOIN pg_class ref_cls ON ref_cls.oid = con.confrelid
         JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[1]
         JOIN pg_attribute ref_a ON ref_a.attrelid = con.confrelid AND ref_a.attnum = con.confkey[1]
         WHERE nsp.nspname = current_schema()
           AND con.contype = 'f'
           AND array_length(con.conkey, 1) = 1
           AND array_length(con.confkey, 1) = 1
         ORDER BY cls.relname, a.attname, con.conname`,
      );
      candidates = (result?.rows ?? []) as FkRow[];
    } else {
      const result = await knex.raw(
        `SELECT k.TABLE_NAME AS tableName,
                k.CONSTRAINT_NAME AS constraintName,
                k.COLUMN_NAME AS columnName,
                k.REFERENCED_TABLE_NAME AS targetTable,
                k.REFERENCED_COLUMN_NAME AS targetColumn,
                CASE WHEN UPPER(r.DELETE_RULE) = 'NO ACTION' THEN 'RESTRICT' ELSE r.DELETE_RULE END AS onDelete
         FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
         JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS r
           ON k.CONSTRAINT_SCHEMA = r.CONSTRAINT_SCHEMA
          AND k.TABLE_NAME = r.TABLE_NAME
          AND k.CONSTRAINT_NAME = r.CONSTRAINT_NAME
         WHERE k.TABLE_SCHEMA = DATABASE()
           AND k.REFERENCED_TABLE_NAME IS NOT NULL
         ORDER BY k.TABLE_NAME, k.CONSTRAINT_NAME, k.ORDINAL_POSITION`,
      );
      const rawRows = (result?.[0] ?? []) as FkRow[];
      const constraintCounts = new Map<string, number>();
      for (const row of rawRows) {
        const key = `${row.tableName}\0${row.constraintName}`;
        constraintCounts.set(key, (constraintCounts.get(key) ?? 0) + 1);
      }
      candidates = rawRows.filter(
        (row) => constraintCounts.get(`${row.tableName}\0${row.constraintName}`) === 1,
      );
    }

    const groups = new Map<string, FkRow[]>();
    for (const row of candidates) {
      if (
        !row.tableName ||
        !row.constraintName ||
        !row.columnName ||
        !row.targetTable ||
        !row.targetColumn
      ) {
        continue;
      }
      const key =
        dbType === 'mysql'
          ? `${row.tableName.toLowerCase()}\0${row.columnName.toLowerCase()}\0${row.targetTable.toLowerCase()}\0${row.targetColumn.toLowerCase()}`
          : `${row.tableName}\0${row.columnName}\0${row.targetTable}\0${row.targetColumn}`;
      const list = groups.get(key);
      if (list) {
        list.push(row);
      } else {
        groups.set(key, [row]);
      }
    }

    const duplicateGroups = Array.from(groups.values()).filter(
      (list) => list.length > 1,
    );
    if (duplicateGroups.length === 0) {
      return 0;
    }

    type RelationHint = {
      id: any;
      constraintName: string | null;
      onDelete: string;
    };
    const coreNames = await this.systemCoreTableResolver.getNames();
    const hintsByKey = new Map<string, RelationHint[]>();
    if (
      (await knex.schema.hasTable(coreNames.table)) &&
      (await knex.schema.hasTable(coreNames.relation))
    ) {
      const rows = await knex(`${coreNames.relation} as r`)
        .leftJoin(
          `${coreNames.table} as sourceTable`,
          'r.sourceTableId',
          'sourceTable.id',
        )
        .select('r.*', 'sourceTable.name as sourceTableName');
      for (const rel of rows ?? []) {
        if (!this.isSqlOwningRelation(rel) || !rel.sourceTableName) continue;
        const fkColumn =
          rel.foreignKeyColumn || getForeignKeyColumnName(rel.propertyName);
        const hintKey =
          dbType === 'mysql'
            ? `${String(rel.sourceTableName).toLowerCase()}\0${String(fkColumn).toLowerCase()}`
            : `${rel.sourceTableName}\0${fkColumn}`;
        const list = hintsByKey.get(hintKey) ?? [];
        list.push({
          id: rel.id,
          constraintName: rel.constraintName ?? null,
          onDelete: resolveSqlRelationOnDelete(rel),
        });
        hintsByKey.set(hintKey, list);
      }
    }

    let dropped = 0;
    for (const group of duplicateGroups) {
      const sorted = [...group].sort((a, b) =>
        a.constraintName.localeCompare(b.constraintName),
      );
      const first = sorted[0]!;
      const hintKey =
        dbType === 'mysql'
          ? `${first.tableName.toLowerCase()}\0${first.columnName.toLowerCase()}`
          : `${first.tableName}\0${first.columnName}`;
      const hints = hintsByKey.get(hintKey);
      const hint = hints?.[0];
      const canonicalName = getShortFkConstraintName(
        first.tableName,
        first.columnName,
        'src',
      ).toLowerCase();

      const scoreFk = (fk: FkRow): number => {
        const matchesOnDelete = hint
          ? String(fk.onDelete ?? '').toUpperCase() ===
            hint.onDelete.toUpperCase()
          : false;
        const matchesHintExact = Boolean(
          hint?.constraintName && fk.constraintName === hint.constraintName,
        );
        const matchesHintCi = Boolean(
          hint?.constraintName &&
            fk.constraintName.toLowerCase() ===
              hint.constraintName.toLowerCase(),
        );
        const matchesCanonicalCi =
          fk.constraintName.toLowerCase() === canonicalName;
        return (
          (matchesOnDelete ? 8 : 0) +
          (matchesHintExact ? 4 : matchesHintCi ? 3 : 0) +
          (matchesCanonicalCi ? 1 : 0)
        );
      };

      let kept = sorted[0]!;
      let bestScore = scoreFk(kept);
      for (let i = 1; i < sorted.length; i++) {
        const candidate = sorted[i]!;
        const candidateScore = scoreFk(candidate);
        if (candidateScore > bestScore) {
          kept = candidate;
          bestScore = candidateScore;
        }
      }

      const droppedNames = new Set<string>();
      for (const fk of sorted) {
        if (fk === kept) continue;
        await knex.raw(
          generateDropForeignKeySQL(fk.tableName, fk.constraintName, dbType),
        );
        dropped++;
        droppedNames.add(fk.constraintName);
        this.log(
          `Dropped duplicate FK ${fk.tableName}.${fk.columnName} (${fk.constraintName}, keeping ${kept.constraintName})`,
        );
      }

      if (hints && droppedNames.size > 0) {
        for (const h of hints) {
          if (h.constraintName && droppedNames.has(h.constraintName)) {
            await knex(coreNames.relation)
              .where({ id: h.id })
              .update({ constraintName: kept.constraintName });
          }
        }
      }
    }

    return dropped;
  }

  private async findSqlForeignKeyConstraintName(
    knex: Knex,
    tableName: string,
    columnName: string,
  ): Promise<string | null> {
    const client = String(
      (knex.client?.config as any)?.client || '',
    ).toLowerCase();
    if (client.includes('pg') || client.includes('postgres')) {
      return findPgForeignKeyConstraintName(knex, tableName, columnName);
    }
    if (client.includes('mysql') || client.includes('maria')) {
      const result = await knex.raw(
        `
        SELECT CONSTRAINT_NAME AS constraint_name
        FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = ?
          AND COLUMN_NAME = ?
          AND REFERENCED_TABLE_NAME IS NOT NULL
        ORDER BY CONSTRAINT_NAME
        LIMIT 1
      `,
        [tableName, columnName],
      );
      return result[0]?.[0]?.constraint_name || null;
    }
    return null;
  }
}
