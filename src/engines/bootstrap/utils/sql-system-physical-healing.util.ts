import type { Knex } from 'knex';
import {
  applySqlColumnModifications,
  setSqlColumnNullable,
} from '../../../shared/utils/provision-schema-migration';
import type { ColumnModifyDef } from '../../../shared/types/schema-migration.types';
import {
  buildSqlForeignKeyContracts,
  buildSqlIndexContracts,
  buildSqlUniqueContracts,
} from '../../knex/utils/sql-physical-schema-contract';
import {
  compareSchemas,
  getCurrentDatabaseSchema,
  loadAllCurrentDatabaseSchemas,
} from '../../knex/utils/provision/schema-comparison';
import { parseSnapshotToSchema } from '../../knex/utils/provision/schema-parser';

const AUTO_TIMESTAMP_COLUMNS = ['createdAt', 'updatedAt'] as const;
type CurrentDatabaseSchema = Awaited<
  ReturnType<typeof getCurrentDatabaseSchema>
>;

function groupKey(columns: string[]): string {
  return columns.map((column) => column.toLowerCase()).join('|');
}

async function ensureAutoTimestampColumns(
  knex: Knex,
  tableName: string,
  knownColumns?: Set<string>,
): Promise<number> {
  const missing: string[] = [];
  for (const columnName of AUTO_TIMESTAMP_COLUMNS) {
    const exists = knownColumns
      ? knownColumns.has(columnName)
      : await knex.schema.hasColumn(tableName, columnName);
    if (!exists) {
      missing.push(columnName);
    }
  }
  if (missing.length === 0) return 0;

  const isPostgres = String(knex.client.config.client)
    .toLowerCase()
    .includes('pg');
  await knex.schema.alterTable(tableName, (table) => {
    for (const columnName of missing) {
      const column = isPostgres
        ? table.timestamp(columnName, { useTz: true })
        : table.timestamp(columnName);
      column.defaultTo(knex.fn.now());
    }
  });
  return missing.length;
}

async function repairTargetNullability(
  knex: Knex,
  tableName: string,
  definition: Record<string, any>,
  current: CurrentDatabaseSchema,
): Promise<number> {
  const currentColumns = new Map(
    current.columns.map((column) => [column.name, column]),
  );
  let repaired = 0;

  for (const column of definition.columns ?? []) {
    if (column.isPrimary) continue;
    const existing = currentColumns.get(column.name);
    const targetNullable = column.isNullable !== false;
    if (!existing || existing.isNullable === targetNullable) continue;
    await setSqlColumnNullable(knex, tableName, column.name, targetNullable);
    existing.isNullable = targetNullable;
    repaired++;
  }

  for (const foreignKey of buildSqlForeignKeyContracts(
    tableName,
    definition.relations ?? [],
  )) {
    const existing = currentColumns.get(foreignKey.columnName);
    if (!existing || existing.isNullable === foreignKey.nullable) continue;
    await setSqlColumnNullable(
      knex,
      tableName,
      foreignKey.columnName,
      foreignKey.nullable,
    );
    existing.isNullable = foreignKey.nullable;
    repaired++;
  }

  return repaired;
}

async function repairTargetEnumColumns(
  knex: Knex,
  tableName: string,
  definition: Record<string, any>,
  current: CurrentDatabaseSchema,
): Promise<number> {
  const currentColumns = new Map(
    current.columns.map((column) => [column.name, column]),
  );
  const modifications: ColumnModifyDef[] = [];

  for (const column of definition.columns ?? []) {
    if (column.type !== 'enum' || !Array.isArray(column.options)) continue;
    const existing = currentColumns.get(column.name);
    if (!existing) continue;
    if (
      existing.type === 'enum' &&
      JSON.stringify(existing.enumValues ?? []) ===
        JSON.stringify(column.options)
    ) {
      continue;
    }
    modifications.push({
      from: {
        name: column.name,
        type: existing.type,
        options: existing.enumValues ?? null,
        isNullable: existing.isNullable,
        defaultValue: existing.defaultValue,
      },
      to: { ...column },
    });
  }

  if (modifications.length === 0) return 0;
  await applySqlColumnModifications(
    knex,
    tableName,
    modifications,
    String(knex.client.config.client),
  );
  return modifications.length;
}

async function repairTargetIndexesAndUniques(
  knex: Knex,
  tableName: string,
  definition: Record<string, any>,
  current: CurrentDatabaseSchema,
): Promise<number> {
  const schema = { tableName, definition, junctionTables: [] };
  const diff = compareSchemas(
    schema as any,
    current,
    knex.client.config.client,
  );
  const target = {
    columns: definition.columns ?? [],
    relations: definition.relations ?? [],
    indexes: definition.indexes ?? [],
    uniques: definition.uniques ?? [],
  };
  const indexContracts = buildSqlIndexContracts(tableName, target);
  const uniqueContracts = buildSqlUniqueContracts(tableName, target);
  let repaired = 0;

  for (const columns of diff.uniquesToAdd) {
    const key = groupKey(columns);
    const contract = uniqueContracts.find(
      (candidate) => groupKey(candidate.physicalColumns) === key,
    );
    await knex.schema.alterTable(tableName, (table) => {
      table.unique(columns, contract?.name);
    });
    repaired++;
  }

  for (const columns of diff.indexesToAdd) {
    const key = groupKey(columns);
    const contract = indexContracts.find(
      (candidate) => groupKey(candidate.physicalColumns) === key,
    );
    await knex.schema.alterTable(tableName, (table) => {
      table.index(columns, contract?.name);
    });
    repaired++;
  }

  return repaired;
}

export async function repairSqlSystemPhysicalTarget(
  knex: Knex,
  snapshot: Record<string, any>,
): Promise<number> {
  const catalog = await loadAllCurrentDatabaseSchemas(knex);
  let repaired = 0;
  for (const schema of parseSnapshotToSchema(snapshot)) {
    if (!schema.definition.isSystem) continue;
    const exists = catalog
      ? catalog.tables.has(schema.tableName)
      : await knex.schema.hasTable(schema.tableName);
    if (!exists) continue;
    const autoTimestampAdded = await ensureAutoTimestampColumns(
      knex,
      schema.tableName,
      catalog?.allColumnNames.get(schema.tableName),
    );
    repaired += autoTimestampAdded;
    let current =
      autoTimestampAdded === 0 && catalog?.schemas.get(schema.tableName)
        ? catalog.schemas.get(schema.tableName)!
        : await getCurrentDatabaseSchema(knex, schema.tableName);
    const enumRepaired = await repairTargetEnumColumns(
      knex,
      schema.tableName,
      schema.definition,
      current,
    );
    repaired += enumRepaired;
    if (enumRepaired > 0) {
      current = await getCurrentDatabaseSchema(knex, schema.tableName);
    }
    repaired += await repairTargetNullability(
      knex,
      schema.tableName,
      schema.definition,
      current,
    );
    repaired += await repairTargetIndexesAndUniques(
      knex,
      schema.tableName,
      schema.definition,
      current,
    );
  }
  return repaired;
}
