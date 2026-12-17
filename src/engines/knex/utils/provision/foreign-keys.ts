import { Knex } from 'knex';
import { KnexTableSchema } from '../../../../shared/types/database-init.types';
import { getErrorMessage } from '../../../../shared/utils/error.util';
import { buildSqlForeignKeyContracts } from '../sql-physical-schema-contract';
import type { SqlForeignKeyContract } from '../../types/sql-physical-schema-contract.types';

export async function addForeignKeys(
  knex: Knex,
  schemas: KnexTableSchema[],
  _dbType: string,
): Promise<void> {
  console.log('🔗 Adding foreign key constraints...');

  const fkOperations: SqlForeignKeyContract[] = [];

  for (const schema of schemas) {
    const { tableName, definition } = schema;

    if (!definition.relations || definition.relations.length === 0) {
      continue;
    }

    fkOperations.push(
      ...buildSqlForeignKeyContracts(tableName, definition.relations as any[]),
    );
  }

  if (fkOperations.length === 0) {
    console.log('✅ No foreign keys to add');
    return;
  }

  const client = String(
    (knex as any).client?.config?.client ?? _dbType ?? '',
  ).toLowerCase();
  const isPostgres = client.includes('pg') || client.includes('postgres');
  const isMysql = client.includes('mysql') || client.includes('maria');
  const existingConstraintNames = new Set<string>();
  const existingGlobalNamesLower = new Set<string>();
  const existingSignatures = new Set<string>();

  const fkNameKey = (tableName: string | undefined, name: string): string =>
    isMysql && tableName
      ? `${tableName.toLowerCase()}\0${name.toLowerCase()}`
      : name.toLowerCase();

  const fkSignature = (
    tableName: string,
    columnName: string,
    targetTable: string,
    targetColumn: string,
  ): string =>
    isMysql
      ? `${tableName.toLowerCase()}\0${columnName.toLowerCase()}\0${targetTable.toLowerCase()}\0${targetColumn.toLowerCase()}`
      : `${tableName}\0${columnName}\0${targetTable}\0${targetColumn}`;

  if (isPostgres) {
    const result = await knex.raw<{
      rows: Array<{
        name: string;
        tableName?: string;
        columnName?: string | null;
        targetTable?: string | null;
        targetColumn?: string | null;
      }>;
    }>(
      `SELECT con.conname AS name,
              cls.relname AS "tableName",
              CASE WHEN array_length(con.conkey, 1) = 1 AND array_length(con.confkey, 1) = 1 THEN a.attname ELSE NULL END AS "columnName",
              CASE WHEN array_length(con.conkey, 1) = 1 AND array_length(con.confkey, 1) = 1 THEN ref_cls.relname ELSE NULL END AS "targetTable",
              CASE WHEN array_length(con.conkey, 1) = 1 AND array_length(con.confkey, 1) = 1 THEN ref_a.attname ELSE NULL END AS "targetColumn"
       FROM pg_constraint con
       JOIN pg_class cls ON cls.oid = con.conrelid
       LEFT JOIN pg_class ref_cls ON ref_cls.oid = con.confrelid
       LEFT JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[1]
       LEFT JOIN pg_attribute ref_a ON ref_a.attrelid = con.confrelid AND ref_a.attnum = con.confkey[1]
       WHERE con.connamespace = current_schema()::regnamespace
         AND con.contype = 'f'`,
    );
    for (const row of result?.rows ?? []) {
      if (row.name) {
        existingConstraintNames.add(row.name);
        existingConstraintNames.add(row.name.toLowerCase());
        existingGlobalNamesLower.add(row.name.toLowerCase());
      }
      if (
        row.tableName &&
        row.columnName &&
        row.targetTable &&
        row.targetColumn
      ) {
        existingSignatures.add(
          fkSignature(
            row.tableName,
            row.columnName,
            row.targetTable,
            row.targetColumn,
          ),
        );
      }
    }
  } else if (isMysql) {
    const result = await knex.raw(
      `SELECT CONSTRAINT_NAME AS name,
              TABLE_NAME AS tableName,
              COLUMN_NAME AS columnName,
              REFERENCED_TABLE_NAME AS targetTable,
              REFERENCED_COLUMN_NAME AS targetColumn
       FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
       WHERE TABLE_SCHEMA = DATABASE()
         AND REFERENCED_TABLE_NAME IS NOT NULL`,
    );
    const rows = (result?.[0] ?? []) as Array<{
      name?: string;
      tableName?: string;
      columnName?: string;
      targetTable?: string;
      targetColumn?: string;
    }>;
    const keyCounts = new Map<string, number>();
    for (const row of rows) {
      if (!row.name) continue;
      const countKey = `${String(row.tableName ?? '').toLowerCase()}\0${row.name.toLowerCase()}`;
      keyCounts.set(countKey, (keyCounts.get(countKey) ?? 0) + 1);
    }
    for (const row of rows) {
      if (!row.name) continue;
      const key = fkNameKey(row.tableName, row.name);
      existingConstraintNames.add(key);
      if (!row.tableName) {
        existingGlobalNamesLower.add(row.name.toLowerCase());
      }
      const countKey = `${String(row.tableName ?? '').toLowerCase()}\0${row.name.toLowerCase()}`;
      if (
        keyCounts.get(countKey) === 1 &&
        row.tableName &&
        row.columnName &&
        row.targetTable &&
        row.targetColumn
      ) {
        existingSignatures.add(
          fkSignature(
            row.tableName,
            row.columnName,
            row.targetTable,
            row.targetColumn,
          ),
        );
      }
    }
  }

  for (const fkOp of fkOperations) {
    const nameKey = fkNameKey(fkOp.tableName, fkOp.constraintName);
    const signature = fkSignature(
      fkOp.tableName,
      fkOp.columnName,
      fkOp.targetTable,
      fkOp.targetColumn,
    );
    const alreadyExists =
      existingConstraintNames.has(nameKey) ||
      existingGlobalNamesLower.has(fkOp.constraintName.toLowerCase()) ||
      (isPostgres &&
        (existingConstraintNames.has(fkOp.constraintName) ||
          existingConstraintNames.has(fkOp.constraintName.toLowerCase()))) ||
      existingSignatures.has(signature);
    if (alreadyExists) {
      console.log(
        `  ⏩ FK already exists: ${fkOp.tableName}.${fkOp.columnName}`,
      );
      continue;
    }
    if (!(await knex.schema.hasColumn(fkOp.tableName, fkOp.columnName))) {
      console.log(
        `  ⏩ FK column missing, deferring: ${fkOp.tableName}.${fkOp.columnName} (column will be created by syncTable relation migration)`,
      );
      continue;
    }
    console.log(
      `  Adding FK: ${fkOp.tableName}.${fkOp.columnName} → ${fkOp.targetTable}.id (onDelete: ${fkOp.onDelete})`,
    );
    try {
      await knex.schema.alterTable(fkOp.tableName, (table) => {
        const fk = table
          .foreign(fkOp.columnName, fkOp.constraintName)
          .references(fkOp.targetColumn)
          .inTable(fkOp.targetTable);

        fk.onDelete(fkOp.onDelete).onUpdate('CASCADE');

        table.index([fkOp.columnName]);
      });
      existingConstraintNames.add(nameKey);
      if (isPostgres) {
        existingConstraintNames.add(fkOp.constraintName);
        existingConstraintNames.add(fkOp.constraintName.toLowerCase());
        existingGlobalNamesLower.add(fkOp.constraintName.toLowerCase());
      }
      existingSignatures.add(signature);
    } catch (error) {
      if (isPostgres) throw error;
      const msg = getErrorMessage(error).toLowerCase();
      if (msg.includes('already exists') || msg.includes('duplicate')) {
        existingConstraintNames.add(nameKey);
        existingSignatures.add(signature);
        console.log(
          `  ⏩ FK already exists: ${fkOp.tableName}.${fkOp.columnName}`,
        );
      } else {
        console.error(
          `  ❌ Failed to add FK ${fkOp.tableName}.${fkOp.columnName}: ${getErrorMessage(error)}`,
        );
      }
    }
  }

  console.log('✅ Foreign keys added');
}
