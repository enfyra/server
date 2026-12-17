import { Knex } from 'knex';
import { KnexTableSchema } from '../../../../shared/types/database-init.types';
import { getKnexColumnType, getPrimaryKeyType } from './schema-parser';
import { compareSchemas, getCurrentDatabaseSchema } from './schema-comparison';
import { getErrorMessage } from '../../../../shared/utils/error.util';
import { dropPostgresColumnCheckConstraints } from './postgres-column-check-constraints';
import { quoteIdentifier } from '../migration/sql-dialect';
import { findPgForeignKeyConstraintNames } from '../pg-catalog-introspection.util';
import {
  buildSqlForeignKeyContracts,
  buildSqlIndexContracts,
  buildSqlUniqueContracts,
  getShortSqlIdentifier,
  getSqlRelationForeignKeyColumn,
  getSqlRelationTargetTable,
  isSqlForeignKeyRelation,
  resolveSqlRelationOnDelete,
} from '../sql-physical-schema-contract';
import {
  addSqlEnumColumn,
  ensureSqlEnumTypes,
  getPostgresEnumTypeName,
} from '../sql-enum.util';
import {
  POSTGRES_TEMPORAL_PHYSICAL_TYPE,
  postgresTemporalPhysicalType,
  postgresTemporalUsingExpression,
} from './postgres-temporal.util';

function rethrowPostgresTransactionError(knex: Knex, error: unknown): void {
  const client = String(knex.client.config.client ?? '').toLowerCase();
  if (client.includes('pg') || client.includes('postgres')) throw error;
}

const SQL_FUNCTION_DEFAULTS = [
  'now',
  'current_timestamp',
  'current_date',
  'current_time',
];

/**
 * Change one column's default. Both engines accept `ALTER COLUMN ... SET/DROP
 * DEFAULT`, but identifiers and function defaults are dialect-specific: MySQL
 * only treats backticks as identifiers (double quotes are string literals
 * unless ANSI_QUOTES is set), and `current_timestamp` is a keyword rather than
 * a callable there.
 */
async function applyColumnDefaultChange(
  knex: Knex,
  tableName: string,
  col: { name: string; type?: string; defaultValue?: any },
): Promise<void> {
  const isPostgres = /pg|postgres/.test(
    String(knex.client.config.client ?? '').toLowerCase(),
  );
  const quote = (identifier: string) =>
    isPostgres ? `"${identifier}"` : `\`${identifier.replace(/`/g, '``')}\``;
  const alter = (clause: string) =>
    `ALTER TABLE ${quote(tableName)} ALTER COLUMN ${quote(col.name)} ${clause}`;

  if (col.defaultValue === undefined || col.defaultValue === null) {
    await knex.raw(alter('DROP DEFAULT'));
    return;
  }
  if (col.type === 'boolean') {
    const def =
      col.defaultValue === true ||
      col.defaultValue === 1 ||
      String(col.defaultValue).toLowerCase() === 'true' ||
      String(col.defaultValue) === '1';
    await knex.raw(alter(`SET DEFAULT ${def ? 'true' : 'false'}`));
    return;
  }
  if (typeof col.defaultValue === 'string') {
    if (SQL_FUNCTION_DEFAULTS.includes(col.defaultValue.toLowerCase())) {
      // Postgres takes a bare call (`now()`). MySQL 8.0.13+ only accepts a
      // function default as a parenthesized expression, so a bare `now()`
      // there is a syntax error that fails the whole DDL.
      const expression = `${col.defaultValue}()`;
      await knex.raw(
        alter(`SET DEFAULT ${isPostgres ? expression : `(${expression})`}`),
      );
      return;
    }
    await knex.raw(
      alter(`SET DEFAULT '${col.defaultValue.replace(/'/g, "''")}'`),
    );
    return;
  }
  await knex.raw(alter(`SET DEFAULT ${col.defaultValue}`));
}

/**
 * Apply ALTER COLUMN type change for the supported subset of knex column types.
 * Throws explicitly on unsupported types so the schema migration fails loudly
 * instead of silently skipping the change.
 */
export function applyAlterColumnType(
  table: Knex.AlterTableBuilder,
  knexType: string,
  columnName: string,
  tableName: string,
): Knex.ColumnBuilder {
  switch (knexType) {
    case 'integer':
      return table.integer(columnName).alter();
    case 'string':
      return table.string(columnName, 255).alter();
    case 'date':
      return table.date(columnName).alter();
    default:
      throw new Error(
        `ALTER COLUMN to type "${knexType}" is not supported for column "${columnName}" on table "${tableName}". Drop and recreate the column instead, or extend sync-table.ts to handle this type.`,
      );
  }
}
export async function applyColumnMigrations(
  knex: Knex,
  tableName: string,
  diff: ReturnType<typeof compareSchemas>,
  _schemas: KnexTableSchema[],
): Promise<void> {
  const dbType = knex.client.config.client;
  if (diff.columnsToAdd.length > 0) {
    console.log(
      `  📝 Adding ${diff.columnsToAdd.length} column(s) to ${tableName}:`,
    );
    for (const col of diff.columnsToAdd) {
      console.log(`    + ${col.name} (${col.type})`);
    }
    await ensureSqlEnumTypes(knex, tableName, diff.columnsToAdd, dbType);
    await knex.schema.alterTable(tableName, (table) => {
      for (const col of diff.columnsToAdd) {
        let column: Knex.ColumnBuilder;
        const knexType = getKnexColumnType(col);
        switch (knexType) {
          case 'integer':
            column = table.integer(col.name);
            break;
          case 'bigInteger':
            column = table.bigInteger(col.name);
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
            // MySQL stores the aware contract as a UTC wall clock in DATETIME; a
            // `TIMESTAMP` column would be re-read through the session zone and cap
            // out at 2038.
            column =
              dbType === 'mysql2'
                ? table.datetime(col.name)
                : table.timestamp(col.name);
            break;
          case 'datetime':
            column = dbType === 'mysql2'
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
          case 'enum':
            if (Array.isArray(col.options)) {
              column = addSqlEnumColumn(
                table,
                tableName,
                col.name,
                col.options,
                dbType,
              );
            } else {
              column = table.text(col.name);
            }
            break;
          default:
            column = table.text(col.name);
        }
        if (col.isNullable === false) {
          column.notNullable();
        } else {
          column.nullable();
        }
        if (col.defaultValue !== undefined && col.defaultValue !== null) {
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
        if (col.isUnique) {
          column.unique();
        }
        if (
          col.type === 'datetime' ||
          col.type === 'timestamp' ||
          col.type === 'date'
        ) {
          table.index(
            [col.name, 'id'],
            getShortSqlIdentifier('idx', tableName, col.name),
          );
        }
      }
    });
    for (const col of diff.columnsToAdd) {
      if (col.defaultValue !== undefined && col.defaultValue !== null) {
        await knex(tableName)
          .whereNull(col.name)
          .update({ [col.name]: col.defaultValue });
      }
    }
  }
  if (diff.columnsToRemove.length > 0) {
  }
  if (diff.columnsToModify.length > 0) {
    console.log(
      `  ✏️  Modifying ${diff.columnsToModify.length} column(s) in ${tableName}:`,
    );
    for (const { column: col, changes } of diff.columnsToModify) {
      console.log(`    ~ ${col.name} (${changes.join(', ')})`);
    }
    if (dbType === 'mysql2') {
      for (const { column: col, changes } of diff.columnsToModify) {
        if (
          col.type === 'enum' &&
          Array.isArray(col.options) &&
          changes.includes('type')
        ) {
          console.log(`    Converting ${col.name} from ${col.name} to ENUM...`);
          const enumValues = col.options
            .map((val: string) => `'${val.replace(/'/g, "''")}'`)
            .join(',');
          const nullable = col.isNullable === false ? 'NOT NULL' : 'NULL';
          const defaultValue = col.defaultValue
            ? `DEFAULT '${col.defaultValue.replace(/'/g, "''")}'`
            : '';
          await knex.raw(
            `ALTER TABLE \`${tableName}\` MODIFY COLUMN \`${col.name}\` ENUM(${enumValues}) ${nullable} ${defaultValue}`.trim(),
          );
          continue;
        }
      }
      for (const { column: col, changes } of diff.columnsToModify) {
        if (
          changes.includes('enum-options') &&
          col.type === 'enum' &&
          Array.isArray(col.options)
        ) {
          const currentEnumResult = await knex.raw(
            `
            SELECT COLUMN_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = ?
              AND COLUMN_NAME = ?
          `,
            [tableName, col.name],
          );
          if (currentEnumResult[0]?.length > 0) {
            const currentColumnType = currentEnumResult[0][0].COLUMN_TYPE;
            const enumMatch = currentColumnType.match(/^enum\((.+)\)$/i);
            const currentEnumValues = enumMatch
              ? enumMatch[1]
                  .split(',')
                  .map((val: string) => val.trim().replace(/^'|'$/g, ''))
              : [];
            const newEnumValues = col.options || [];
            const valueMap: Record<string, string> = {};
            for (const oldVal of currentEnumValues) {
              const match = newEnumValues.find(
                (newVal: string) =>
                  newVal.toLowerCase() === oldVal.toLowerCase(),
              );
              if (match && oldVal !== match) {
                valueMap[oldVal] = match;
              }
            }
            for (const [oldVal, newVal] of Object.entries(valueMap)) {
              await knex(tableName)
                .where(col.name, oldVal)
                .update({ [col.name]: newVal });
            }
            const enumValues = newEnumValues
              .map((val: string) => `'${val.replace(/'/g, "''")}'`)
              .join(',');
            const nullable = col.isNullable === false ? 'NOT NULL' : 'NULL';
            const defaultValue = col.defaultValue
              ? `DEFAULT '${col.defaultValue.replace(/'/g, "''")}'`
              : '';
            await knex.raw(
              `ALTER TABLE \`${tableName}\` MODIFY COLUMN \`${col.name}\` ENUM(${enumValues}) ${nullable} ${defaultValue}`.trim(),
            );
            continue;
          }
        }
      }
      for (const { column: col, changes } of diff.columnsToModify) {
        if (
          changes.includes('enum-options') ||
          (changes.includes('type') && col.type === 'enum')
        ) {
          continue;
        }
        const knexType = getKnexColumnType(col);
        let sqlType = knexType;
        const typeMap: Record<string, string> = {
          integer: 'INT',
          bigInteger: 'BIGINT',
          string: 'VARCHAR(255)',
          text: 'TEXT',
          longtext: 'LONGTEXT',
          boolean: 'TINYINT(1)',
          uuid: 'CHAR(36)',
          // MySQL has no zone-bearing column type, so the aware contract comes from
          // the connection instead: the driver serializes every Date from its UTC
          // components and the session reads in UTC. DATETIME is the physical target
          // because it stores that wall clock verbatim, which keeps the value
          // independent of the session zone and avoids the 2038 ceiling.
          timestamp: 'DATETIME(3)',
          datetime: 'DATETIME(3)',
          date: 'DATE',
          json: 'LONGTEXT',
          float: 'FLOAT',
        };
        sqlType = typeMap[knexType] || 'TEXT';
        const nullable = col.isNullable === false ? 'NOT NULL' : 'NULL';
        await knex.raw(
          `ALTER TABLE \`${tableName}\` MODIFY COLUMN \`${col.name}\` ${sqlType} ${nullable}`,
        );
      }
    } else {
      for (const { column: col, changes } of diff.columnsToModify) {
        if (
          col.type === 'enum' &&
          Array.isArray(col.options) &&
          changes.includes('type')
        ) {
          const newEnumType = getPostgresEnumTypeName(tableName, col.name);
          const newEnumValues = col.options || [];

          // Check actual current type in database
          const currentTypeResult = await knex.raw(
            `
            SELECT data_type, udt_name
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name = ?
              AND column_name = ?
          `,
            [tableName, col.name],
          );
          const currentType =
            currentTypeResult.rows[0]?.udt_name ||
            currentTypeResult.rows[0]?.data_type;

          // Skip if already an ENUM type
          if (currentType && currentType.endsWith('_enum')) {
            console.log(
              `    ⏩ Column ${col.name} is already ENUM (${currentType}), skipping migration`,
            );
            continue;
          }

          console.log(
            `    Converting ${col.name} from ${currentType || 'varchar/text'} to ENUM...`,
          );

          try {
            const defaultResult = await knex.raw(
              `
              SELECT column_default
              FROM information_schema.columns
              WHERE table_schema = current_schema()
                AND table_name = ?
                AND column_name = ?
            `,
              [tableName, col.name],
            );
            const currentDefault = defaultResult.rows[0]?.column_default;
            const hasDefault = !!currentDefault;

            if (hasDefault) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" DROP DEFAULT`,
              );
            }

            await dropPostgresColumnCheckConstraints(knex, tableName, col.name);

            if (currentType !== 'text') {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE text USING "${col.name}"::text`,
              );
            }

            const enumValues = newEnumValues
              .map((val: string) => `'${val.replace(/'/g, "''")}'`)
              .join(', ');
            await knex.raw(`DROP TYPE IF EXISTS "${newEnumType}" CASCADE`);
            await knex.raw(
              `CREATE TYPE "${newEnumType}" AS ENUM (${enumValues})`,
            );
            await knex.raw(
              `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE "${newEnumType}" USING "${col.name}"::"${newEnumType}"`,
            );

            if (hasDefault) {
              let defaultVal = currentDefault;
              if (defaultVal && defaultVal.includes('::')) {
                defaultVal = defaultVal.split('::')[0];
              }
              defaultVal = defaultVal?.replace(/^'|'$/g, '');
              if (col.defaultValue) {
                defaultVal = col.defaultValue;
              }
              if (defaultVal) {
                await knex.raw(
                  `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" SET DEFAULT '${defaultVal.replace(/'/g, "''")}'`,
                );
              }
            } else if (col.defaultValue) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" SET DEFAULT '${col.defaultValue.replace(/'/g, "''")}'`,
              );
            }

            if (col.isNullable === false) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" SET NOT NULL`,
              );
            }

            console.log(
              `    ✅ Converted ${col.name} to ENUM(${col.options.join(', ')})`,
            );
          } catch (error) {
            rethrowPostgresTransactionError(knex, error);
            console.log(
              `    ⚠️  Failed to convert ${col.name} to ENUM: ${getErrorMessage(error)}`,
            );
          }

          continue;
        }
      }
      for (const { column: col, changes } of diff.columnsToModify) {
        if (
          changes.includes('enum-options') &&
          col.type === 'enum' &&
          Array.isArray(col.options)
        ) {
          const enumTypeResult = await knex.raw(
            `
            SELECT udt_name
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name = ?
              AND column_name = ?
          `,
            [tableName, col.name],
          );
          if (enumTypeResult.rows.length > 0) {
            const oldEnumType = enumTypeResult.rows[0].udt_name;
            const newEnumType = getPostgresEnumTypeName(tableName, col.name);
            const currentEnumResult = await knex.raw(
              `
              SELECT e.enumlabel
              FROM pg_enum e
              JOIN pg_type t ON e.enumtypid = t.oid
              JOIN pg_namespace n ON n.oid = t.typnamespace
              WHERE n.nspname = current_schema()
                AND t.typname = ?
              ORDER BY e.enumsortorder
            `,
              [oldEnumType],
            );
            const currentEnumValues = currentEnumResult.rows.map(
              (r: any) => r.enumlabel,
            );
            const newEnumValues = col.options || [];
            const valueMap: Record<string, string> = {};
            for (const oldVal of currentEnumValues) {
              const match = newEnumValues.find(
                (newVal: string) =>
                  newVal.toLowerCase() === oldVal.toLowerCase(),
              );
              if (match && oldVal !== match) {
                valueMap[oldVal] = match;
              }
            }
            const defaultResult = await knex.raw(
              `
              SELECT column_default
              FROM information_schema.columns
              WHERE table_schema = current_schema()
                AND table_name = ?
                AND column_name = ?
            `,
              [tableName, col.name],
            );
            const currentDefault = defaultResult.rows[0]?.column_default;
            const hasDefault = !!currentDefault;
            if (hasDefault) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" DROP DEFAULT`,
              );
            }
            await knex.raw(
              `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE text USING "${col.name}"::text`,
            );
            for (const [oldVal, newVal] of Object.entries(valueMap)) {
              await knex(tableName)
                .where(col.name, oldVal)
                .update({ [col.name]: newVal });
            }
            await dropPostgresColumnCheckConstraints(knex, tableName, col.name);
            const enumValues = newEnumValues
              .map((val: string) => `'${val.replace(/'/g, "''")}'`)
              .join(', ');
            await knex.raw(`DROP TYPE IF EXISTS "${newEnumType}" CASCADE`);
            await knex.raw(
              `CREATE TYPE "${newEnumType}" AS ENUM (${enumValues})`,
            );
            await knex.raw(
              `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE "${newEnumType}" USING "${col.name}"::"${newEnumType}"`,
            );
            if (hasDefault) {
              let defaultVal = currentDefault;
              if (defaultVal && defaultVal.includes('::')) {
                defaultVal = defaultVal.split('::')[0];
              }
              defaultVal = defaultVal?.replace(/^'|'$/g, '');
              if (defaultVal && valueMap[defaultVal]) {
                defaultVal = valueMap[defaultVal];
              } else if (col.defaultValue) {
                defaultVal = col.defaultValue;
              }
              if (defaultVal) {
                await knex.raw(
                  `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" SET DEFAULT '${defaultVal.replace(/'/g, "''")}'`,
                );
              }
            } else if (col.defaultValue) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" SET DEFAULT '${col.defaultValue.replace(/'/g, "''")}'`,
              );
            }
            if (oldEnumType !== newEnumType) {
              try {
                await knex.raw(`DROP TYPE IF EXISTS "${oldEnumType}" CASCADE`);
              } catch (error) {
                rethrowPostgresTransactionError(knex, error);
              }
            }
            continue;
          }
        }
      }
      for (const { column: col, changes } of diff.columnsToModify) {
        if (changes.includes('enum-options')) {
          continue;
        }
        if (changes.includes('default')) {
          try {
            await applyColumnDefaultChange(knex, tableName, col);
          } catch (error) {
            rethrowPostgresTransactionError(knex, error);
          }
        }
        if (changes.includes('type') && col.type !== 'enum') {
          const knexType = getKnexColumnType(col);
          const currentTypeResult = await knex.raw(
            `
          SELECT data_type, udt_name
          FROM information_schema.columns
          WHERE table_schema = current_schema()
            AND table_name = ?
            AND column_name = ?
        `,
            [tableName, col.name],
          );
          const currentDataType = currentTypeResult.rows[0]?.data_type;
          const currentUdtName = currentTypeResult.rows[0]?.udt_name;
          const isCurrentJson =
            currentDataType === 'jsonb' || currentUdtName === 'jsonb';
          const isCurrentText =
            currentDataType === 'text' || currentUdtName === 'text';
          // PostgreSQL has one unbounded text type, so `longtext` converges to it
          // exactly as `text` does.
          if (knexType === 'text' || knexType === 'longtext') {
            if (isCurrentJson) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE text USING "${col.name}"::text`,
              );
            } else if (!isCurrentText) {
              await knex.raw(
                `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE text USING "${col.name}"::text`,
              );
            }
          } else if (postgresTemporalPhysicalType(col.type) !== null) {
            // The conversion names UTC instead of inheriting the session zone, so a
            // zone-less column's stored wall clock lands on the instant it means.
            await knex.raw(
              `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" TYPE ${POSTGRES_TEMPORAL_PHYSICAL_TYPE} USING ${postgresTemporalUsingExpression(`"${col.name}"`, currentUdtName ?? currentDataType)}`,
            );
          } else {
            await knex.schema.alterTable(tableName, (table) => {
              const column = applyAlterColumnType(
                table,
                knexType,
                col.name,
                tableName,
              );
              if (col.isNullable === false) {
                column.notNullable();
              } else {
                column.nullable();
              }
            });
          }
        }
        if (changes.includes('nullable')) {
          if (col.isNullable === false) {
            await knex.raw(
              `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" SET NOT NULL`,
            );
          } else {
            await knex.raw(
              `ALTER TABLE "${tableName}" ALTER COLUMN "${col.name}" DROP NOT NULL`,
            );
          }
        }
      }
    }
  }
}
export async function applyRelationMigrations(
  knex: Knex,
  tableName: string,
  diff: ReturnType<typeof compareSchemas>,
  schemas: KnexTableSchema[],
): Promise<void> {
  if (diff.relationsToRemove.length > 0) {
  }
  if (diff.relationsToAdd.length > 0) {
    const m2oRelations = diff.relationsToAdd.filter((r) =>
      isSqlForeignKeyRelation(r as any),
    );
    if (m2oRelations.length > 0) {
      console.log(
        `  📝 Adding ${m2oRelations.length} relation(s) to ${tableName}:`,
      );
      for (const rel of m2oRelations) {
        const [foreignKey] = buildSqlForeignKeyContracts(tableName, [
          rel as any,
        ]);
        if (!foreignKey) continue;
        const fkColumn = foreignKey.columnName;
        console.log(`    + ${fkColumn} → ${foreignKey.targetTable}.id`);
        const targetPkType = getPrimaryKeyType(schemas, foreignKey.targetTable);
        try {
          const hasCol = await knex.schema.hasColumn(tableName, fkColumn);
          if (!hasCol) {
            await knex.schema.alterTable(tableName, (table) => {
              let col;
              if (targetPkType === 'uuid') {
                col = table.uuid(fkColumn);
              } else {
                col = table.integer(fkColumn).unsigned();
              }
              if (rel.isNullable === false) {
                col.notNullable();
              } else {
                col.nullable();
              }
            });
          }
          await knex.schema.alterTable(tableName, (table) => {
            const fk = table
              .foreign(fkColumn, foreignKey.constraintName)
              .references(foreignKey.targetColumn)
              .inTable(foreignKey.targetTable);
            fk.onDelete(foreignKey.onDelete).onUpdate(foreignKey.onUpdate);
          });
        } catch (error) {
          rethrowPostgresTransactionError(knex, error);
          const msg = getErrorMessage(error).toLowerCase();
          if (msg.includes('already exists') || msg.includes('duplicate')) {
            console.log(
              `    ⏩ Relation ${fkColumn} already exists on ${tableName}`,
            );
          } else {
            console.error(
              `    ❌ Failed to add relation ${fkColumn} on ${tableName}: ${getErrorMessage(error)}`,
            );
          }
        }
      }
    }
  }
}
export async function applyIndexAndUniqueMigrations(
  knex: Knex,
  tableName: string,
  diff: ReturnType<typeof compareSchemas>,
  definition: KnexTableSchema['definition'],
): Promise<void> {
  const uniqueContracts = buildSqlUniqueContracts(tableName, definition);
  const indexContracts = buildSqlIndexContracts(tableName, definition);
  const contractName = (columns: string[], kind: 'unique' | 'index'): string => {
    const matches = (kind === 'unique' ? uniqueContracts : indexContracts).filter(
      (contract) =>
        contract.physicalColumns.length === columns.length &&
        contract.physicalColumns.every(
          (column, position) =>
            column.toLowerCase() === columns[position]?.toLowerCase(),
        ),
    );
    const [match] = matches;
    if (matches.length !== 1 || match === undefined) {
      throw new Error(
        `Expected exactly one ${kind} contract for ${tableName}(${columns.join(', ')})`,
      );
    }
    return match.name;
  };
  const normalizeCols = (cols: string[] | string): string[] => {
    if (Array.isArray(cols)) return cols;
    return String(cols || '')
      .split(',')
      .map((c) => c.trim())
      .filter(Boolean);
  };
  if (
    diff.uniquesToAdd.length === 0 &&
    diff.uniquesToRemove.length === 0 &&
    diff.indexesToAdd.length === 0 &&
    diff.indexesToRemove.length === 0
  ) {
    return;
  }
  console.log(`  ⚙️  Syncing uniques/indexes for ${tableName}`);
  if (diff.uniquesToRemove.length > 0) {
    for (const u of diff.uniquesToRemove) {
      const colsArr = normalizeCols(u.columns);
      try {
        await knex.schema.alterTable(tableName, (table) => {
          if (u.name) {
            table.dropUnique(colsArr, u.name);
          } else {
            table.dropUnique(colsArr);
          }
        });
        console.log(`    - Dropped UNIQUE (${colsArr.join(', ')})`);
      } catch (err: any) {
        rethrowPostgresTransactionError(knex, err);
        console.log(
          `    ⚠️  Failed to drop UNIQUE (${colsArr.join(', ')}): ${err?.message}`,
        );
      }
    }
  }
  if (diff.indexesToRemove.length > 0) {
    for (const idx of diff.indexesToRemove) {
      const colsArr = normalizeCols(idx.columns);
      try {
        await knex.schema.alterTable(tableName, (table) => {
          if (idx.name) {
            table.dropIndex(colsArr, idx.name);
          } else {
            table.dropIndex(colsArr);
          }
        });
        console.log(`    - Dropped INDEX (${colsArr.join(', ')})`);
      } catch (err: any) {
        rethrowPostgresTransactionError(knex, err);
        console.log(
          `    ⚠️  Failed to drop INDEX (${colsArr.join(', ')}): ${err?.message}`,
        );
      }
    }
  }
  if (diff.uniquesToAdd.length > 0) {
    for (const cols of diff.uniquesToAdd) {
      const colsArr = normalizeCols(cols);
      try {
        await knex.schema.alterTable(tableName, (table) => {
          table.unique(colsArr, contractName(colsArr, 'unique'));
        });
        console.log(`    + Added UNIQUE (${colsArr.join(', ')})`);
      } catch (err: any) {
        rethrowPostgresTransactionError(knex, err);
        console.log(
          `    ⚠️  Failed to add UNIQUE (${colsArr.join(', ')}): ${err?.message}`,
        );
      }
    }
  }
  if (diff.indexesToAdd.length > 0) {
    for (const cols of diff.indexesToAdd) {
      const colsArr = normalizeCols(cols);
      try {
        await knex.schema.alterTable(tableName, (table) => {
          table.index(colsArr, contractName(colsArr, 'index'));
        });
        console.log(`    + Added INDEX (${colsArr.join(', ')})`);
      } catch (err: any) {
        rethrowPostgresTransactionError(knex, err);
        console.log(
          `    ⚠️  Failed to add INDEX (${colsArr.join(', ')}): ${err?.message}`,
        );
      }
    }
  }
}
export async function syncTable(
  knex: Knex,
  schema: KnexTableSchema,
  schemas: KnexTableSchema[],
  options: { additiveOnly?: boolean } = {},
): Promise<void> {
  const { tableName } = schema;
  const currentSchema = await getCurrentDatabaseSchema(knex, tableName);
  const detectedDiff = compareSchemas(
    schema,
    currentSchema,
    knex.client.config.client,
  );
  const diff = options.additiveOnly
    ? {
        ...detectedDiff,
        columnsToRemove: [],
        columnsToModify: [],
        relationsToRemove: [],
        uniquesToRemove: [],
        indexesToRemove: [],
      }
    : detectedDiff;
  const hasChanges =
    diff.columnsToAdd.length > 0 ||
    diff.columnsToRemove.length > 0 ||
    diff.columnsToModify.length > 0 ||
    diff.relationsToAdd.length > 0 ||
    diff.relationsToRemove.length > 0 ||
    diff.uniquesToAdd.length > 0 ||
    diff.uniquesToRemove.length > 0 ||
    diff.indexesToAdd.length > 0 ||
    diff.indexesToRemove.length > 0;
  if (!hasChanges) {
    const updatedOnDelete = !options.additiveOnly
      ? await syncRelationOnDeleteChanges(knex, tableName, schema)
      : false;
    if (updatedOnDelete) {
      console.log(`✅ Synced table: ${tableName}`);
    } else {
      console.log(`⏩ No changes for table: ${tableName}`);
    }
    return;
  }
  console.log(`🔄 Syncing table: ${tableName}`);
  await applyColumnMigrations(knex, tableName, diff, schemas);
  await applyRelationMigrations(knex, tableName, diff, schemas);
  await applyIndexAndUniqueMigrations(knex, tableName, diff, schema.definition);
  if (!options.additiveOnly) {
    await syncRelationOnDeleteChanges(knex, tableName, schema);
  }
  console.log(`✅ Synced table: ${tableName}`);
}
async function syncRelationOnDeleteChanges(
  knex: Knex,
  tableName: string,
  schema: KnexTableSchema,
): Promise<boolean> {
  const dbType = knex.client.config.client;
  const client = String(dbType ?? '').toLowerCase();
  const isPostgres = client.includes('pg') || client.includes('postgres');
  const isMysql = client.includes('mysql') || client.includes('maria');
  let updated = false;
  const hasOnDeleteColumn = await knex.schema.hasColumn(
    'enfyra_relation',
    'onDelete',
  );
  if (!hasOnDeleteColumn) {
    await ensureSqlEnumTypes(
      knex,
      'enfyra_relation',
      [{ name: 'onDelete', type: 'enum', options: ['CASCADE', 'RESTRICT', 'SET NULL'] }],
      dbType,
    );
    await knex.schema.alterTable('enfyra_relation', (table) => {
      addSqlEnumColumn(
        table,
        'enfyra_relation',
        'onDelete',
        ['CASCADE', 'RESTRICT', 'SET NULL'],
        dbType,
      )
        .notNullable()
        .defaultTo('SET NULL');
    });
  }
  const tableDefRow = await knex('enfyra_table')
    .where('name', tableName)
    .first();
  if (!tableDefRow) {
    return false;
  }
  const dbRelations = await knex('enfyra_relation')
    .where('sourceTableId', tableDefRow.id)
    .select('id', 'propertyName', 'type', 'onDelete');
  const snapshotRelations = schema.definition.relations || [];
  for (const snapshotRel of snapshotRelations) {
    const dbRel = dbRelations.find(
      (r) => r.propertyName === snapshotRel.propertyName,
    );
    if (!dbRel) {
      continue;
    }
    const snapshotOnDelete = resolveSqlRelationOnDelete(snapshotRel as any);
    const dbOnDelete = dbRel.onDelete || 'SET NULL';
    if (snapshotOnDelete !== dbOnDelete) {
      console.log(
        `  🔄 Updating onDelete for ${snapshotRel.propertyName}: ${dbOnDelete} → ${snapshotOnDelete}`,
      );
      if (isSqlForeignKeyRelation(snapshotRel as any)) {
        const fkColumn = getSqlRelationForeignKeyColumn(snapshotRel as any);
        const targetTable = getSqlRelationTargetTable(snapshotRel as any);
        const [fkContract] = buildSqlForeignKeyContracts(tableName, [
          snapshotRel as any,
        ]);
        if (isPostgres) {
          const constraintNames = await findPgForeignKeyConstraintNames(
            knex,
            tableName,
            fkColumn,
          );
          for (const constraintName of constraintNames) {
            await knex.raw(
              `ALTER TABLE ${quoteIdentifier(tableName, 'postgres')} DROP CONSTRAINT ${quoteIdentifier(constraintName, 'postgres')}`,
            );
            console.log(`    Dropped FK constraint: ${constraintName}`);
          }
        } else if (isMysql) {
          const fkConstraints = await knex.raw(
            `
            SELECT CONSTRAINT_NAME
            FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = ?
              AND COLUMN_NAME = ?
              AND REFERENCED_TABLE_NAME IS NOT NULL
            ORDER BY CONSTRAINT_NAME
          `,
            [tableName, fkColumn],
          );
          const constraintNames = Array.from(
            new Set<string>(
              (fkConstraints[0] ?? [])
                .map((row: any) => row?.CONSTRAINT_NAME)
                .filter(Boolean),
            ),
          );
          for (const constraintName of constraintNames) {
            await knex.raw(
              `ALTER TABLE ${quoteIdentifier(tableName, 'mysql')} DROP FOREIGN KEY ${quoteIdentifier(constraintName, 'mysql')}`,
            );
            console.log(`    Dropped FK constraint: ${constraintName}`);
          }
        }
        await knex.schema.alterTable(tableName, (table) => {
          const fk = table
            .foreign(fkColumn, fkContract?.constraintName)
            .references(fkContract?.targetColumn || 'id')
            .inTable(targetTable);
          fk.onDelete(snapshotOnDelete).onUpdate('CASCADE');
        });
        console.log(
          `    Recreated FK constraint with onDelete: ${snapshotOnDelete}`,
        );
        await knex.raw(`UPDATE ?? SET ?? = ? WHERE ?? = ?`, [
          'enfyra_relation',
          'onDelete',
          snapshotOnDelete,
          'id',
          dbRel.id,
        ]);
        console.log(
          `    Updated enfyra_relation.onDelete to: ${snapshotOnDelete}`,
        );
        updated = true;
      }
    }
  }
  return updated;
}
