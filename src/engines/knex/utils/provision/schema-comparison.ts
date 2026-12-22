import { Knex } from 'knex';
import {
  ColumnDef,
  RelationDef,
  KnexTableSchema,
} from '../../../../shared/types/database-init.types';
import { getKnexColumnType } from './schema-parser';
import { supportsSqlColumnDefault } from '../migration/sql-generator';
import { readPgForeignKeys } from '../pg-catalog-introspection.util';
import type {
  CurrentDatabaseSchema as CurrentSchema,
  SqlCatalogForeignKeyState,
  SqlCatalogSnapshot,
} from '../../types/sql-catalog-snapshot.types';
import {
  buildSqlIndexContracts,
  buildSqlUniqueContracts,
  getSqlRelationForeignKeyColumn,
  isSqlForeignKeyRelation,
} from '../sql-physical-schema-contract';

function sqlDialect(dbClient?: string): 'mysql' | 'postgres' {
  return /mysql|maria/i.test(String(dbClient ?? '')) ? 'mysql' : 'postgres';
}
function parsePgArray(val: any): string[] {
  if (Array.isArray(val)) return val;
  if (typeof val === 'string' && val.startsWith('{') && val.endsWith('}')) {
    const inner = val.slice(1, -1);
    const result: string[] = [];
    let current = '';
    let inQuotes = false;
    for (let i = 0; i < inner.length; i++) {
      const ch = inner[i];
      if (ch === '"' && inner[i - 1] !== '\\') {
        inQuotes = !inQuotes;
      } else if (ch === ',' && !inQuotes) {
        result.push(current.trim());
        current = '';
      } else {
        current += ch;
      }
    }
    if (current.trim()) result.push(current.trim());
    return result;
  }
  return val ? [String(val)] : [];
}
export type { CurrentSchema as CurrentDatabaseSchema, SqlCatalogSnapshot };

function mapMySqlColumn(col: any) {
  let enumValues: string[] | null = null;
  if (col.type === 'enum' && col.fullType) {
    const enumMatch = col.fullType.match(/^enum\((.+)\)$/i);
    if (enumMatch) {
      enumValues = enumMatch[1]
        .split(',')
        .map((val: string) => val.trim().replace(/^'|'$/g, ''));
    }
  }
  return {
    name: col.name,
    type: col.type === 'enum' ? 'enum' : col.type,
    isNullable: col.isNullable === 'YES',
    defaultValue: col.defaultValue,
    enumValues,
  };
}

function mapPgColumn(col: any) {
  const enumArray = parsePgArray(col.enum_values);
  return {
    name: col.name,
    type: col.type === 'USER-DEFINED' && col.enum_values ? 'enum' : col.type,
    isNullable: col.isNullable === 'YES',
    defaultValue: col.defaultValue,
    enumValues: enumArray.length > 0 ? enumArray : null,
  };
}

function getOrCreateCurrentSchema(
  schemas: Map<string, CurrentSchema>,
  tableName: string,
): CurrentSchema {
  let schema = schemas.get(tableName);
  if (!schema) {
    schema = { columns: [], foreignKeys: [], uniques: [], indexes: [] };
    schemas.set(tableName, schema);
  }
  return schema;
}

export async function loadAllCurrentDatabaseSchemas(
  knex: Knex,
): Promise<SqlCatalogSnapshot | null> {
  if (typeof knex?.raw !== 'function') return null;
  const dbType = knex.client?.config?.client;
  if (dbType !== 'mysql2' && dbType !== 'pg') return null;

  const tables = new Set<string>();
  const allColumnNames = new Map<string, Set<string>>();
  const schemas = new Map<string, CurrentSchema>();
  const foreignKeys = new Map<string, SqlCatalogForeignKeyState[]>();
  const primaryKeys = new Map<string, string[]>();

  if (dbType === 'mysql2') {
    const [tablesResult, columnsResult, fkResult, pkResult, indexResult] =
      await Promise.all([
        knex.raw(
          `SELECT TABLE_NAME as tableName
           FROM INFORMATION_SCHEMA.TABLES
           WHERE TABLE_SCHEMA = DATABASE()
             AND TABLE_TYPE = 'BASE TABLE'`,
        ),
        knex.raw(
          `SELECT
             TABLE_NAME as tableName,
             COLUMN_NAME as name,
             DATA_TYPE as type,
             IS_NULLABLE as isNullable,
             COLUMN_DEFAULT as defaultValue,
             COLUMN_TYPE as fullType
           FROM INFORMATION_SCHEMA.COLUMNS
           WHERE TABLE_SCHEMA = DATABASE()
           ORDER BY TABLE_NAME, ORDINAL_POSITION`,
        ),
        knex.raw(
          `SELECT
             kcu.TABLE_NAME AS tableName,
             kcu.CONSTRAINT_NAME AS constraintName,
             kcu.COLUMN_NAME AS columnName,
             kcu.REFERENCED_TABLE_NAME AS targetTable,
             kcu.REFERENCED_COLUMN_NAME AS targetColumn,
             CASE
               WHEN UPPER(rc.DELETE_RULE) = 'NO ACTION' THEN 'RESTRICT'
               ELSE rc.DELETE_RULE
             END AS onDelete
           FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
           JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
             ON kcu.CONSTRAINT_SCHEMA = rc.CONSTRAINT_SCHEMA
            AND kcu.TABLE_NAME = rc.TABLE_NAME
            AND kcu.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
           WHERE kcu.TABLE_SCHEMA = DATABASE()
             AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
           ORDER BY kcu.TABLE_NAME, kcu.CONSTRAINT_NAME`,
        ),
        knex.raw(
          `SELECT TABLE_NAME AS tableName, COLUMN_NAME AS columnName
           FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
           WHERE TABLE_SCHEMA = DATABASE()
             AND CONSTRAINT_NAME = 'PRIMARY'
           ORDER BY TABLE_NAME, ORDINAL_POSITION`,
        ),
        knex.raw(
          `SELECT
             TABLE_NAME as tableName,
             INDEX_NAME as indexName,
             NON_UNIQUE as isNonUnique,
             GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) as columns
           FROM INFORMATION_SCHEMA.STATISTICS
           WHERE TABLE_SCHEMA = DATABASE()
             AND INDEX_NAME != 'PRIMARY'
           GROUP BY TABLE_NAME, INDEX_NAME, NON_UNIQUE`,
        ),
      ]);

    for (const row of tablesResult[0] ?? []) {
      const name = String(row.tableName ?? '');
      if (!name) continue;
      tables.add(name);
      getOrCreateCurrentSchema(schemas, name);
    }
    for (const col of columnsResult[0] ?? []) {
      const tableName = String(col.tableName ?? '');
      const colName = String(col.name ?? '');
      if (!tableName || !colName) continue;
      let colSet = allColumnNames.get(tableName);
      if (!colSet) {
        colSet = new Set<string>();
        allColumnNames.set(tableName, colSet);
      }
      colSet.add(colName);
      if (
        colName !== 'id' &&
        colName !== 'createdAt' &&
        colName !== 'updatedAt'
      ) {
        getOrCreateCurrentSchema(schemas, tableName).columns.push(
          mapMySqlColumn(col),
        );
      }
    }
    for (const fk of fkResult[0] ?? []) {
      const tableName = String(fk.tableName ?? '');
      if (!tableName) continue;
      let list = foreignKeys.get(tableName);
      if (!list) {
        list = [];
        foreignKeys.set(tableName, list);
      }
      list.push({
        constraintName: fk.constraintName,
        columnName: fk.columnName,
        targetTable: fk.targetTable,
        targetColumn: fk.targetColumn,
        onDelete: fk.onDelete,
      });
      getOrCreateCurrentSchema(schemas, tableName).foreignKeys.push({
        column: fk.columnName,
        references: fk.targetColumn,
        referencesTable: fk.targetTable,
      });
    }
    for (const row of pkResult[0] ?? []) {
      const tableName = String(row.tableName ?? '');
      if (!tableName) continue;
      let list = primaryKeys.get(tableName);
      if (!list) {
        list = [];
        primaryKeys.set(tableName, list);
      }
      list.push(row.columnName);
    }
    for (const row of indexResult[0] ?? []) {
      const tableName = String(row.tableName ?? '');
      if (!tableName) continue;
      const schema = getOrCreateCurrentSchema(schemas, tableName);
      const entry = {
        name: row.indexName,
        columns: String(row.columns).split(','),
      };
      if (row.isNonUnique === 0 || row.isNonUnique === '0') {
        schema.uniques.push(entry);
      } else if (row.isNonUnique === 1 || row.isNonUnique === '1') {
        schema.indexes.push(entry);
      }
    }
    return { tables, allColumnNames, schemas, foreignKeys, primaryKeys };
  }

  const [tablesResult, columnsResult, fkResult, pkResult, indexResult] =
    await Promise.all([
      knex.raw(
        `SELECT table_name as "tableName"
         FROM information_schema.tables
         WHERE table_schema = current_schema()
           AND table_type = 'BASE TABLE'`,
      ),
      knex.raw(
        `SELECT
           c.table_name as "tableName",
           c.column_name as name,
           c.data_type as type,
           c.is_nullable as "isNullable",
           c.column_default as "defaultValue",
           CASE
             WHEN c.data_type = 'USER-DEFINED' AND t.typtype = 'e' THEN
               (SELECT array_agg(e.enumlabel ORDER BY e.enumsortorder)
                FROM pg_enum e
                WHERE e.enumtypid = t.oid)
             ELSE NULL
           END as enum_values
         FROM information_schema.columns c
         LEFT JOIN pg_type t ON t.typname = c.udt_name
           AND t.typnamespace = (SELECT oid FROM pg_namespace WHERE nspname = c.udt_schema)
         WHERE c.table_schema = current_schema()
         ORDER BY c.table_name, c.ordinal_position`,
      ),
      knex.raw(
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
         JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS u(attnum, ref_attnum, ord) ON true
         JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
         JOIN pg_attribute ref_a ON ref_a.attrelid = con.confrelid AND ref_a.attnum = u.ref_attnum
         WHERE nsp.nspname = current_schema()
           AND con.contype = 'f'
         ORDER BY cls.relname, con.conname, u.ord`,
      ),
      knex.raw(
        `SELECT cls.relname AS "tableName",
                a.attname AS "columnName"
         FROM pg_constraint con
         JOIN pg_class cls ON cls.oid = con.conrelid
         JOIN pg_namespace nsp ON nsp.oid = cls.relnamespace
         JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord) ON true
         JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
         WHERE nsp.nspname = current_schema()
           AND con.contype = 'p'
         ORDER BY cls.relname, u.ord`,
      ),
      knex.raw(
        `SELECT
           t.relname as "tableName",
           i.relname as index_name,
           ix.indisunique as is_unique,
           array_agg(a.attname ORDER BY array_position(ix.indkey, a.attnum)) as columns
         FROM pg_class t
         JOIN pg_namespace n ON n.oid = t.relnamespace
         JOIN pg_index ix ON t.oid = ix.indrelid
         JOIN pg_class i ON i.oid = ix.indexrelid
         JOIN unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
         WHERE n.nspname = current_schema()
           AND ix.indisprimary = false
         GROUP BY t.relname, i.relname, ix.indisunique`,
      ),
    ]);

  for (const row of tablesResult.rows ?? []) {
    const name = String(row.tableName ?? '');
    if (!name) continue;
    tables.add(name);
    getOrCreateCurrentSchema(schemas, name);
  }
  for (const col of columnsResult.rows ?? []) {
    const tableName = String(col.tableName ?? '');
    const colName = String(col.name ?? '');
    if (!tableName || !colName) continue;
    let colSet = allColumnNames.get(tableName);
    if (!colSet) {
      colSet = new Set<string>();
      allColumnNames.set(tableName, colSet);
    }
    colSet.add(colName);
    if (
      colName !== 'id' &&
      colName !== 'createdAt' &&
      colName !== 'updatedAt'
    ) {
      getOrCreateCurrentSchema(schemas, tableName).columns.push(
        mapPgColumn(col),
      );
    }
  }
  for (const fk of fkResult.rows ?? []) {
    const tableName = String(fk.tableName ?? '');
    if (!tableName) continue;
    let list = foreignKeys.get(tableName);
    if (!list) {
      list = [];
      foreignKeys.set(tableName, list);
    }
    list.push({
      constraintName: fk.constraintName,
      columnName: fk.columnName,
      targetTable: fk.targetTable,
      targetColumn: fk.targetColumn,
      onDelete: fk.onDelete,
    });
    getOrCreateCurrentSchema(schemas, tableName).foreignKeys.push({
      column: fk.columnName,
      references: fk.targetColumn,
      referencesTable: fk.targetTable,
    });
  }
  for (const row of pkResult.rows ?? []) {
    const tableName = String(row.tableName ?? '');
    if (!tableName) continue;
    let list = primaryKeys.get(tableName);
    if (!list) {
      list = [];
      primaryKeys.set(tableName, list);
    }
    list.push(row.columnName);
  }
  for (const row of indexResult.rows ?? []) {
    const tableName = String(row.tableName ?? '');
    if (!tableName) continue;
    const schema = getOrCreateCurrentSchema(schemas, tableName);
    const entry = {
      name: row.index_name,
      columns: parsePgArray(row.columns),
    };
    if (row.is_unique === true) {
      schema.uniques.push(entry);
    } else if (row.is_unique === false) {
      schema.indexes.push(entry);
    }
  }
  return { tables, allColumnNames, schemas, foreignKeys, primaryKeys };
}

export async function getCurrentDatabaseSchema(
  knex: Knex,
  tableName: string,
): Promise<CurrentSchema> {
  const dbType = knex.client.config.client;
  if (dbType === 'mysql2') {
    const columnsResult = await knex.raw(
      `
      SELECT
        COLUMN_NAME as name,
        DATA_TYPE as type,
        IS_NULLABLE as isNullable,
        COLUMN_DEFAULT as defaultValue,
        COLUMN_TYPE as fullType
      FROM INFORMATION_SCHEMA.COLUMNS
      WHERE TABLE_SCHEMA = DATABASE()
        AND TABLE_NAME = ?
        AND COLUMN_NAME NOT IN ('id', 'createdAt', 'updatedAt')
      ORDER BY ORDINAL_POSITION
    `,
      [tableName],
    );
    const fkResult = await knex.raw(
      `
      SELECT
        COLUMN_NAME as \`column\`,
        REFERENCED_COLUMN_NAME as \`references\`,
        REFERENCED_TABLE_NAME as referencesTable
      FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
      WHERE TABLE_SCHEMA = DATABASE()
        AND TABLE_NAME = ?
        AND REFERENCED_TABLE_NAME IS NOT NULL
    `,
      [tableName],
    );
    const indexResult = await knex.raw(
      `
      SELECT
        INDEX_NAME as indexName,
        NON_UNIQUE as isNonUnique,
        GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) as columns
      FROM INFORMATION_SCHEMA.STATISTICS
      WHERE TABLE_SCHEMA = DATABASE()
        AND TABLE_NAME = ?
        AND INDEX_NAME != 'PRIMARY'
      GROUP BY INDEX_NAME, NON_UNIQUE
    `,
      [tableName],
    );
    return {
      columns: columnsResult[0].map((col: any) => {
        let enumValues = null;
        if (col.type === 'enum' && col.fullType) {
          const enumMatch = col.fullType.match(/^enum\((.+)\)$/i);
          if (enumMatch) {
            enumValues = enumMatch[1]
              .split(',')
              .map((val: string) => val.trim().replace(/^'|'$/g, ''));
          }
        }
        return {
          name: col.name,
          type: col.type === 'enum' ? 'enum' : col.type,
          isNullable: col.isNullable === 'YES',
          defaultValue: col.defaultValue,
          enumValues: enumValues,
        };
      }),
      foreignKeys: fkResult[0],
      uniques: indexResult[0]
        .filter((row: any) => row.isNonUnique === 0 || row.isNonUnique === '0')
        .map((row: any) => ({
          name: row.indexName,
          columns: String(row.columns).split(','),
        })),
      indexes: indexResult[0]
        .filter((row: any) => row.isNonUnique === 1 || row.isNonUnique === '1')
        .map((row: any) => ({
          name: row.indexName,
          columns: String(row.columns).split(','),
        })),
    };
  } else if (dbType === 'pg') {
    const columnsResult = await knex.raw(
      `
      SELECT
        c.column_name as name,
        c.data_type as type,
        c.is_nullable as "isNullable",
        c.column_default as "defaultValue",
        CASE
          WHEN c.data_type = 'USER-DEFINED' AND t.typtype = 'e' THEN
            (SELECT array_agg(e.enumlabel ORDER BY e.enumsortorder)
             FROM pg_enum e
             WHERE e.enumtypid = t.oid)
          ELSE NULL
        END as enum_values
      FROM information_schema.columns c
      LEFT JOIN pg_type t ON t.typname = c.udt_name
      WHERE c.table_schema = current_schema()
        AND c.table_name = ?
        AND c.column_name NOT IN ('id', 'createdAt', 'updatedAt')
      ORDER BY c.ordinal_position
    `,
      [tableName],
    );
    const pgForeignKeys = await readPgForeignKeys(knex, tableName);
    const indexResult = await knex.raw(
      `
      SELECT
        i.relname as index_name,
        ix.indisunique as is_unique,
        array_agg(a.attname ORDER BY array_position(ix.indkey, a.attnum)) as columns
      FROM pg_class t
      JOIN pg_namespace n ON n.oid = t.relnamespace
      JOIN pg_index ix ON t.oid = ix.indrelid
      JOIN pg_class i ON i.oid = ix.indexrelid
      JOIN unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
      JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
      WHERE n.nspname = current_schema()
        AND t.relname = ?
        AND ix.indisprimary = false
      GROUP BY i.relname, ix.indisunique
    `,
      [tableName],
    );
    return {
      columns: columnsResult.rows.map((col: any) => ({
        name: col.name,
        type:
          col.type === 'USER-DEFINED' && col.enum_values ? 'enum' : col.type,
        isNullable: col.isNullable === 'YES',
        defaultValue: col.defaultValue,
        enumValues:
          parsePgArray(col.enum_values).length > 0
            ? parsePgArray(col.enum_values)
            : null,
      })),
      foreignKeys: pgForeignKeys.map((row) => ({
        column: row.columnName,
        references: row.targetColumn,
        referencesTable: row.targetTable,
      })),
      uniques: indexResult.rows
        .filter((row: any) => row.is_unique === true)
        .map((row: any) => ({
          name: row.index_name,
          columns: parsePgArray(row.columns),
        })),
      indexes: indexResult.rows
        .filter((row: any) => row.is_unique === false)
        .map((row: any) => ({
          name: row.index_name,
          columns: parsePgArray(row.columns),
        })),
    };
  }
  return { columns: [], foreignKeys: [], uniques: [], indexes: [] };
}
export function compareSchemas(
  snapshotSchema: KnexTableSchema,
  currentSchema: CurrentSchema,
  dbClient?: string,
): {
  columnsToAdd: ColumnDef[];
  columnsToRemove: string[];
  columnsToModify: Array<{ column: ColumnDef; changes: string[] }>;
  relationsToAdd: RelationDef[];
  relationsToRemove: string[];
  uniquesToAdd: string[][];
  uniquesToRemove: Array<{ columns: string[]; name?: string }>;
  indexesToAdd: string[][];
  indexesToRemove: Array<{ columns: string[]; name?: string }>;
} {
  const diff = {
    columnsToAdd: [] as ColumnDef[],
    columnsToRemove: [] as string[],
    columnsToModify: [] as Array<{ column: ColumnDef; changes: string[] }>,
    relationsToAdd: [] as RelationDef[],
    relationsToRemove: [] as string[],
    uniquesToAdd: [] as string[][],
    uniquesToRemove: [] as Array<{ columns: string[]; name?: string }>,
    indexesToAdd: [] as string[][],
    indexesToRemove: [] as Array<{ columns: string[]; name?: string }>,
  };
  const snapshotColumns = snapshotSchema.definition.columns.filter(
    (col) =>
      !col.isPrimary && col.name !== 'createdAt' && col.name !== 'updatedAt',
  );
  const snapshotColumnNames = new Set(snapshotColumns.map((c) => c.name));
  const currentColumnNamesSet = new Set(
    currentSchema.columns.map((c) => c.name),
  );
  for (const col of snapshotColumns) {
    if (!currentColumnNamesSet.has(col.name)) {
      diff.columnsToAdd.push(col);
    }
  }
  const snapshotFkColumnNames = new Set<string>();
  if (snapshotSchema.definition.relations) {
    for (const rel of snapshotSchema.definition.relations) {
      if (rel.type === 'many-to-one' || rel.type === 'one-to-one') {
        const fkColumn = getSqlRelationForeignKeyColumn(rel as any);
        snapshotFkColumnNames.add(fkColumn);
      }
    }
  }
  for (const col of currentSchema.columns) {
    if (snapshotColumnNames.has(col.name)) {
      continue;
    }
    const isCurrentFkColumn = currentSchema.foreignKeys.some(
      (fk) => fk.column === col.name,
    );
    if (isCurrentFkColumn && !snapshotFkColumnNames.has(col.name)) {
      continue;
    }
    if (snapshotFkColumnNames.has(col.name)) {
      continue;
    }
    diff.columnsToRemove.push(col.name);
  }
  for (const snapshotCol of snapshotColumns) {
    const currentCol = currentSchema.columns.find(
      (c) => c.name === snapshotCol.name,
    );
    if (currentCol) {
      const changes: string[] = [];
      const snapshotType = getKnexColumnType(snapshotCol);
      if (
        snapshotType !== currentCol.type &&
        !isTypeCompatible(snapshotType, currentCol.type, dbClient)
      ) {
        changes.push('type');
      }
      if (
        snapshotCol.type === 'enum' &&
        Array.isArray(snapshotCol.options) &&
        Array.isArray(currentCol.enumValues)
      ) {
        const currentEnumValues = currentCol.enumValues || [];
        const snapshotEnumValues = snapshotCol.options || [];
        const enumValuesMatch =
          currentEnumValues.length === snapshotEnumValues.length &&
          currentEnumValues.every(
            (val: string, idx: number) => val === snapshotEnumValues[idx],
          );
        if (!enumValuesMatch) {
          changes.push('enum-options');
        }
      }
      const snapshotNullable = snapshotCol.isNullable !== false;
      if (snapshotNullable !== currentCol.isNullable) {
        changes.push('nullable');
      }

      const snapshotDefault =
        snapshotCol.defaultValue === undefined
          ? null
          : snapshotCol.defaultValue;
      const currentDefault = normalizeDbDefaultValue(currentCol.defaultValue);
      // MySQL cannot express a plain default for some column types (text, blob,
      // json). The DDL generator omits the clause for those, so comparing them
      // here would report a mismatch the engine can never satisfy.
      if (
        supportsSqlColumnDefault(snapshotCol, sqlDialect(dbClient)) &&
        !isDefaultEquivalent(snapshotDefault, currentDefault, snapshotCol.type)
      ) {
        changes.push('default');
      }

      if (changes.length > 0) {
        diff.columnsToModify.push({ column: snapshotCol, changes });
      }
    }
  }
  const snapshotFkColumns = new Set<string>();
  if (snapshotSchema.definition.relations) {
    for (const rel of snapshotSchema.definition.relations) {
      if (isSqlForeignKeyRelation(rel as any)) {
        snapshotFkColumns.add(getSqlRelationForeignKeyColumn(rel as any));
      }
    }
  }
  const currentFkColumns = new Set(
    currentSchema.foreignKeys.map((fk) => fk.column),
  );
  const currentColumnNames = new Set(currentSchema.columns.map((c) => c.name));
  if (snapshotSchema.definition.relations) {
    for (const rel of snapshotSchema.definition.relations) {
      if (isSqlForeignKeyRelation(rel as any)) {
        const fkColumn = getSqlRelationForeignKeyColumn(rel as any);
        if (
          !currentFkColumns.has(fkColumn) &&
          !currentColumnNames.has(fkColumn)
        ) {
          diff.relationsToAdd.push(rel);
        }
      }
    }
  }
  for (const fk of currentSchema.foreignKeys) {
    if (!snapshotFkColumns.has(fk.column)) {
      diff.relationsToRemove.push(fk.column);
    }
  }
  const normalizeGroup = (cols: string[] | string): string => {
    const arr = Array.isArray(cols) ? cols : String(cols || '').split(',');
    return arr.map((c) => c.trim().toLowerCase()).join('|');
  };
  const snapshotUniqueGroups = buildSqlUniqueContracts(
    snapshotSchema.tableName,
    snapshotSchema.definition,
  ).map((unique) => unique.physicalColumns);
  const snapshotIndexGroups = buildSqlIndexContracts(
    snapshotSchema.tableName,
    snapshotSchema.definition,
  ).map((index) => index.physicalColumns);
  const currentUniqueMap = new Map<
    string,
    { columns: string[]; name?: string }
  >();
  for (const u of currentSchema.uniques || []) {
    const key = normalizeGroup(u.columns || []);
    currentUniqueMap.set(key, { columns: u.columns || [], name: u.name });
  }
  const currentIndexMap = new Map<
    string,
    { columns: string[]; name?: string }
  >();
  for (const idx of currentSchema.indexes || []) {
    const key = normalizeGroup(idx.columns || []);
    currentIndexMap.set(key, { columns: idx.columns || [], name: idx.name });
  }
  for (const group of snapshotUniqueGroups) {
    const key = normalizeGroup(group);
    if (!currentUniqueMap.has(key)) {
      diff.uniquesToAdd.push(group);
    }
  }
  for (const [key, info] of currentUniqueMap.entries()) {
    const existsInSnapshot = snapshotUniqueGroups.some(
      (g) => normalizeGroup(g) === key,
    );
    if (!existsInSnapshot) {
      diff.uniquesToRemove.push(info);
    }
  }
  for (const group of snapshotIndexGroups) {
    const key = normalizeGroup(group);
    if (!currentIndexMap.has(key)) {
      diff.indexesToAdd.push(group);
    }
  }
  const fkColumnSet = new Set(
    currentSchema.foreignKeys.map((fk) => fk.column.toLowerCase()),
  );
  for (const [key, info] of currentIndexMap.entries()) {
    const existsInSnapshot = snapshotIndexGroups.some(
      (g) => normalizeGroup(g) === key,
    );
    if (!existsInSnapshot) {
      const isFkBackingIndex =
        info.columns.length === 1 &&
        info.columns.some((column) => fkColumnSet.has(column.toLowerCase()));
      if (isFkBackingIndex) continue;
      diff.indexesToRemove.push(info);
    }
  }
  return diff;
}

function normalizeDbDefaultValue(value: any): any {
  if (value == null) return null;
  if (typeof value === 'string') {
    const v = value.trim();
    if (v.toLowerCase() === 'null') return null;
    if (v.startsWith("'") && v.endsWith("'")) return v.slice(1, -1);
    const m = v.match(/^'(.*)'::/);
    if (m) return m[1];
    const numericMatch = v.match(/^(-?\d+(?:\.\d+)?)::/);
    if (numericMatch) return numericMatch[1];
    if (v === 'true' || v === 'false') return v === 'true';
    const num = Number(v);
    if (!isNaN(num) && v !== '') return num;
    return v;
  }
  return value;
}

function isDefaultEquivalent(
  snapshotDefault: any,
  currentDefault: any,
  colType: string,
): boolean {
  if (snapshotDefault == null && currentDefault == null) return true;
  const sqlFunctions = [
    'now',
    'current_timestamp',
    'current_date',
    'current_time',
  ];
  if (
    typeof snapshotDefault === 'string' &&
    sqlFunctions.includes(snapshotDefault.toLowerCase())
  ) {
    if (typeof currentDefault === 'string') {
      const normalized = currentDefault
        .toLowerCase()
        .replace(/^(now|current_timestamp)\s*\(\s*[0-6]?\s*\)$/, '$1')
        .replace(/[()]/g, '');
      if (sqlFunctions.includes(normalized)) return true;
    }
    return false;
  }
  if (colType === 'boolean') {
    const s =
      snapshotDefault === undefined || snapshotDefault === null
        ? null
        : snapshotDefault === true ||
          snapshotDefault === 1 ||
          String(snapshotDefault).toLowerCase() === 'true' ||
          String(snapshotDefault) === '1';
    const c =
      currentDefault === undefined || currentDefault === null
        ? null
        : currentDefault === true ||
          currentDefault === 1 ||
          String(currentDefault).toLowerCase() === 'true' ||
          String(currentDefault) === '1';
    return s === c;
  }
  return String(snapshotDefault) === String(currentDefault);
}
/**
 * MySQL text capacity ladder. A physically wider column satisfies a narrower
 * contract, so these ranks decide whether a snapshot type is already satisfied.
 */
const MYSQL_TEXT_WIDTHS: Record<string, number> = {
  tinytext: 1,
  text: 2,
  mediumtext: 3,
  longtext: 4,
};

export function isTypeCompatible(
  type1: string,
  type2: string,
  dbClient?: string,
): boolean {
  if (type1 === 'enum' || type2 === 'enum') {
    return type1 === 'enum' && type2 === 'enum';
  }
  const normalizedClient = String(dbClient).toLowerCase();
  const isMySql = normalizedClient.includes('mysql');
  const isPostgres =
    normalizedClient.includes('pg') || normalizedClient.includes('postgres');
  if (isMySql && (type1 === 'longtext' || type2 === 'longtext')) {
    // MySQL text widths are ordered, and a physically wider column satisfies a
    // narrower contract. Reporting the narrower snapshot as a mismatch would
    // issue an ALTER that shrinks the column and truncates stored data.
    const textWidth = (type: string) =>
      MYSQL_TEXT_WIDTHS[String(type).toLowerCase()] ?? 0;
    const snapshotWidth = textWidth(type1);
    const currentWidth = textWidth(type2);
    if (snapshotWidth > 0 && currentWidth > 0) {
      return currentWidth >= snapshotWidth;
    }
  }
  if (isPostgres && (type1 === 'longtext' || type2 === 'longtext')) {
    return (
      (type1 === 'longtext' && type2 === 'text') ||
      (type2 === 'longtext' && type1 === 'text') ||
      (type1 === 'longtext' && type2 === 'longtext')
    );
  }
  if (
    isMySql &&
    ((type1 === 'uuid' && ['varchar', 'char'].includes(type2)) ||
      (type2 === 'uuid' && ['varchar', 'char'].includes(type1)))
  ) {
    return true;
  }
  if (type1 === 'date' || type2 === 'date') return type1 === type2;
  if (isPostgres) {
    // The snapshot side carries the logical name while the catalog side carries
    // the physical one, so both spellings resolve to the same contract: a logical
    // temporal column is an instant and its physical target keeps the zone. Only a
    // column that has lost the zone (`timestamp without time zone`) or the time
    // component (`date`) is genuine drift. Collapsing those into the aware label
    // made the drift invisible, so a naive column was never repaired and the same
    // moment compared differently depending on how the client spelled its offset.
    const postgresTemporal = (type: string): string | null => {
      const normalized = String(type).toLowerCase();
      if (
        normalized === 'timestamp with time zone' ||
        normalized === 'timestamptz' ||
        normalized === 'datetime' ||
        normalized === 'timestamp'
      ) {
        return 'aware';
      }
      if (
        normalized === 'timestamp without time zone' ||
        normalized === 'date'
      ) {
        return 'naive';
      }
      return null;
    };
    const left = postgresTemporal(type1);
    const right = postgresTemporal(type2);
    if (left !== null && right !== null) return left === right;
  }
  const compatibleTypes: Record<string, string[]> = {
    integer: ['int', 'integer', 'bigint', 'bigInteger', 'smallint', 'tinyint'],
    string: ['varchar', 'text', 'char', 'character varying'],
    text: ['varchar', 'text', 'longtext', 'mediumtext', 'character varying'],
    timestamp: [
      'timestamp',
      'datetime',
      'timestamp without time zone',
      'timestamp with time zone',
    ],
    boolean: ['tinyint', 'boolean', 'bool'],
    real: ['real', 'float', 'double precision'],
    decimal: ['decimal', 'numeric'],
  };
  for (const [baseType, variants] of Object.entries(compatibleTypes)) {
    if (
      (type1 === baseType || variants.includes(type1)) &&
      (type2 === baseType || variants.includes(type2))
    ) {
      return true;
    }
  }
  return type1 === type2;
}
