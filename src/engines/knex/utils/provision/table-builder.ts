import { Knex } from 'knex';
import { KnexTableSchema } from '../../../../shared/types/database-init.types';
import { getKnexColumnType, getPrimaryKeyType } from './schema-parser';
import { addForeignKeys } from './foreign-keys';
import { createJunctionTables } from './junction-tables';
import {
  buildSqlForeignKeyContracts,
  buildSqlIndexContracts,
  buildSqlUniqueContracts,
} from '../sql-physical-schema-contract';
import { supportsSqlColumnDefault } from '../migration/sql-generator';
import { addSqlEnumColumn, ensureSqlEnumTypes } from '../sql-enum.util';

export function buildTableSchema(
  table: Knex.CreateTableBuilder,
  schema: KnexTableSchema,
  dbType: string,
  schemas: KnexTableSchema[],
  knex: Knex,
): void {
  const { definition } = schema;
  const { tableName } = schema;
  const normalizedDbType = String(dbType ?? '').toLowerCase();
  const isPostgres =
    normalizedDbType.includes('pg') || normalizedDbType.includes('postgres');
  const isMysql =
    normalizedDbType.includes('mysql') || normalizedDbType.includes('maria');

  for (const col of definition.columns) {
    let column: Knex.ColumnBuilder;

    const knexType = getKnexColumnType(col);

    if (col.isPrimary && col.isGenerated) {
      if (col.type === 'uuid') {
        if (isPostgres) {
          column = table
            .uuid(col.name)
            .primary()
            .defaultTo(knex.raw('gen_random_uuid()'));
        } else {
          column = table.uuid(col.name).primary();
        }
      } else {
        column = table.increments(col.name).primary();
      }
    } else if (col.type === 'enum' && Array.isArray(col.options)) {
      column = addSqlEnumColumn(
        table,
        tableName,
        col.name,
        col.options,
        dbType,
      );
    } else {
      switch (knexType) {
        case 'integer':
          column = table.integer(col.name);
          break;
        case 'bigInteger':
          column = table.bigInteger(col.name);
          break;
        case 'smallint':
          column = table.integer(col.name);
          break;
        case 'string':
          column = table.string(col.name, 255);
          break;
        case 'text':
          column = table.text(col.name);
          break;
        case 'longtext':
          column = table.text(col.name, 'longtext');
          break;
        case 'boolean':
          column = table.boolean(col.name);
          break;
        case 'uuid':
          column = table.uuid(col.name);
          break;
        case 'timestamp':
        case 'datetime':
          // MySQL keeps the aware contract as a UTC wall clock in DATETIME(3); a
          // `TIMESTAMP` column would be re-read through the session zone and cap
          // out at 2038.
          column = isMysql
            ? table.datetime(col.name, { precision: 3 })
            : table.timestamp(col.name, { useTz: true });
          break;
        case 'date':
          column = table.date(col.name);
          break;
        case 'float':
          column = table.float(col.name);
          break;
        case 'simple-json':
          column = table.text(col.name, 'longtext');
          break;
        default:
          column = table.text(col.name);
      }
    }

    if (col.isNullable === false) {
      column.notNullable();
    } else {
      column.nullable();
    }

    if (
      col.defaultValue !== undefined &&
      col.defaultValue !== null &&
      supportsSqlColumnDefault(col, dbType)
    ) {
      if (
        typeof col.defaultValue === 'string' &&
        col.defaultValue.toLowerCase() === 'now'
      ) {
        if (isMysql && (knexType === 'datetime' || knexType === 'timestamp')) {
          column.defaultTo(knex.fn.now(3));
        } else {
          column.defaultTo(knex.fn.now());
        }
      } else {
        if (col.type === 'boolean') {
          let defVal: any = col.defaultValue;
          if (typeof defVal === 'number') defVal = defVal === 1;
          else if (typeof defVal === 'string') {
            const t = defVal.trim().toLowerCase();
            if (t === '1' || t === 'true') defVal = true;
            else if (t === '0' || t === 'false') defVal = false;
          }
          column.defaultTo(!!defVal);
        } else {
          column.defaultTo(col.defaultValue);
        }
      }
    }

    if (col.isUnique) {
      column.unique();
    }

    if (col.description) {
      column.comment(col.description);
    }
  }

  const foreignKeys = buildSqlForeignKeyContracts(
    schema.tableName,
    definition.relations as any[],
  );
  for (const foreignKey of foreignKeys) {
    const targetPkType = getPrimaryKeyType(schemas, foreignKey.targetTable);

    let col;
    if (targetPkType === 'uuid') {
      if (isPostgres) {
        col = table.uuid(foreignKey.columnName);
      } else {
        col = table.string(foreignKey.columnName, 36);
      }
    } else {
      col = table.integer(foreignKey.columnName).unsigned();
    }

    if (!foreignKey.nullable) {
      col.notNullable();
    } else {
      col.nullable();
    }
  }

  if (isPostgres) {
    table.timestamp('createdAt', { useTz: true }).defaultTo(knex.fn.now());
    table.timestamp('updatedAt', { useTz: true }).defaultTo(knex.fn.now());
  } else {
    table.datetime('createdAt').defaultTo(knex.fn.now());
    table.datetime('updatedAt').defaultTo(knex.fn.now());
  }

  for (const unique of buildSqlUniqueContracts(tableName, definition)) {
    table.unique(unique.physicalColumns, unique.name);
  }

  for (const index of buildSqlIndexContracts(tableName, definition)) {
    table.index(index.physicalColumns, index.name);
  }
}

export async function createTable(
  knex: Knex,
  schema: KnexTableSchema,
  dbType: string,
  schemas: KnexTableSchema[],
): Promise<void> {
  const { tableName } = schema;

  console.log(`📝 Creating table: ${tableName}`);

  await ensureSqlEnumTypes(knex, tableName, schema.definition.columns, dbType);
  await knex.schema.createTable(tableName, (table) => {
    buildTableSchema(table, schema, dbType, schemas, knex);
  });

  console.log(`✅ Created table: ${tableName}`);
}

export async function createAllTables(
  knex: Knex,
  schemas: KnexTableSchema[],
  dbType: string,
): Promise<void> {
  console.log('🚀 Creating all tables...');

  for (const schema of schemas) {
    const exists = await knex.schema.hasTable(schema.tableName);
    if (!exists) {
      try {
        await createTable(knex, schema, dbType, schemas);
      } catch (error) {
        if (/pg|postgres/i.test(String(dbType ?? ''))) throw error;
        const nowExists = await knex.schema.hasTable(schema.tableName);
        if (nowExists) {
          console.log(
            `⏩ Table created by another instance: ${schema.tableName}`,
          );
        } else {
          throw error;
        }
      }
    } else {
      console.log(`⏩ Table already exists: ${schema.tableName}`);
    }
  }

  await addForeignKeys(knex, schemas, dbType);

  await createJunctionTables(knex, schemas);

  console.log('✅ All tables created successfully!');
}
