import { DatabaseType } from '../../../../shared/types/query-builder.types';
import {
  postgresTemporalPhysicalType,
  postgresTemporalUsingExpression,
} from '../provision/postgres-temporal.util';

export function quoteIdentifier(
  identifier: string,
  dbType: DatabaseType | string,
): string {
  switch (dbType) {
    case 'mysql':
      return `\`${identifier.replace(/`/g, '``')}\``;
    case 'postgres':
    case 'pg':
      return `"${identifier.replace(/"/g, '""')}"`;
    case 'mongodb':
      return identifier;
    default:
      return `\`${identifier.replace(/`/g, '``')}\``;
  }
}

export function generateRenameTableSQL(
  oldName: string,
  newName: string,
  dbType: 'mysql' | 'postgres',
): string {
  const oldQuoted = quoteIdentifier(oldName, dbType);
  const newQuoted = quoteIdentifier(newName, dbType);

  switch (dbType) {
    case 'mysql':
      return `RENAME TABLE ${oldQuoted} TO ${newQuoted}`;
    case 'postgres':
      return `ALTER TABLE ${oldQuoted} RENAME TO ${newQuoted}`;
    default:
      return `RENAME TABLE ${oldQuoted} TO ${newQuoted}`;
  }
}

export function generateRenameColumnSQL(
  tableName: string,
  oldColumnName: string,
  newColumnName: string,
  dbType: 'mysql' | 'postgres',
): string {
  const table = quoteIdentifier(tableName, dbType);
  const oldCol = quoteIdentifier(oldColumnName, dbType);
  const newCol = quoteIdentifier(newColumnName, dbType);

  switch (dbType) {
    case 'postgres':
      return `ALTER TABLE ${table} RENAME COLUMN ${oldCol} TO ${newCol}`;
    default:
      return `ALTER TABLE ${table} RENAME COLUMN ${oldCol} TO ${newCol}`;
  }
}

export function generateModifyColumnSQL(
  tableName: string,
  columnName: string,
  columnDef: string,
  dbType: 'mysql' | 'postgres',
  oldColumn?: any,
  currentPhysicalType?: string,
): string | string[] {
  const table = quoteIdentifier(tableName, dbType);
  const column = quoteIdentifier(columnName, dbType);

  switch (dbType) {
    case 'mysql':
      return `ALTER TABLE ${table} MODIFY COLUMN ${column} ${columnDef}`;
    case 'postgres': {
      const statements: string[] = [];

      let typeOnly = columnDef;
      let hasNotNull = false;
      let hasDefault = false;
      let defaultValue = '';
      let checkConstraint: string | null = null;

      if (/\s+NOT\s+NULL/i.test(typeOnly)) {
        hasNotNull = true;
        typeOnly = typeOnly.replace(/\s+NOT\s+NULL/i, '').trim();
      }

      const defaultMatch = typeOnly.match(/\s+DEFAULT\s+(.+)$/i);
      if (defaultMatch?.[1] !== undefined) {
        hasDefault = true;
        defaultValue = defaultMatch[1].trim();
        typeOnly = typeOnly.replace(/\s+DEFAULT\s+.+$/i, '').trim();
      }

      const checkMatch = typeOnly.match(/\s+CHECK\s+(.+)$/i);
      if (checkMatch?.[1] !== undefined) {
        checkConstraint = checkMatch[1].trim();
        typeOnly = typeOnly.replace(/\s+CHECK\s+.+$/i, '').trim();
      }

      typeOnly = typeOnly.trim();

      const oldIsEnum =
        oldColumn &&
        (oldColumn.type === 'enum' || oldColumn.type === 'array-select');

      if (oldIsEnum) {
        const constraintName = quoteIdentifier(`chk_${tableName}_${columnName}`, dbType);
        statements.push(
          `ALTER TABLE ${table} DROP CONSTRAINT IF EXISTS ${constraintName}`,
        );
      }

      const droppedDefaultBeforeAlter =
        Boolean(oldColumn) &&
        oldColumn.defaultValue !== null &&
        oldColumn.defaultValue !== undefined;
      if (droppedDefaultBeforeAlter) {
        statements.push(
          `ALTER TABLE ${table} ALTER COLUMN ${column} DROP DEFAULT`,
        );
      }

      let alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly}`;

      if (oldColumn && oldColumn.type) {
        const oldType = String(oldColumn.type).toLowerCase();
        const newType = typeOnly.toLowerCase();

        const isOldString =
          oldType === 'varchar' ||
          oldType === 'character varying' ||
          oldType === 'text' ||
          oldType === 'longtext' ||
          oldType === 'code' ||
          oldType === 'simple-json' ||
          oldType === 'richtext';

        const isNewBigint = newType === 'bigint';
        const isNewInteger =
          newType === 'integer' ||
          newType === 'int' ||
          newType === 'smallint';

        const isNewNumeric =
          newType === 'numeric' ||
          newType === 'decimal' ||
          newType === 'real' ||
          newType === 'double precision' ||
          newType === 'float';

        const isNewDate = newType === 'date';
        const isNewUuid = newType === 'uuid';

        const isNewTimestamptz =
          newType === 'timestamp with time zone' || newType === 'timestamptz';
        const isNewTimestamp =
          newType === 'timestamp' ||
          newType === 'timestamp without time zone';

        const isNewBoolean = newType === 'boolean' || newType === 'bool';

        if (isOldString && isNewBigint) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::BIGINT`;
        } else if (isOldString && isNewInteger) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::INTEGER`;
        } else if (isOldString && isNewNumeric) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::NUMERIC`;
        } else if (isOldString && isNewUuid) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::UUID`;
        } else if (isOldString && isNewDate) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::DATE`;
        } else if (isOldString && isNewTimestamptz) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::TIMESTAMPTZ`;
        } else if (isOldString && isNewTimestamp) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING ${column}::TIMESTAMP`;
        } else if (isOldString && isNewBoolean) {
          alterTypeSql = `ALTER TABLE ${table} ALTER COLUMN ${column} TYPE ${typeOnly} USING (${column}::TEXT = 'true' OR ${column}::TEXT = '1' OR ${column}::TEXT = 't')`;
        }
      }

      // Carrying a zone-less column onto a zone-aware target without a USING clause
      // makes PostgreSQL read the stored wall clock in the session zone, which
      // silently shifts every instant by the server's offset.
      if (!/\s+USING\s+/i.test(alterTypeSql)) {
        const physicalTarget = postgresTemporalPhysicalType(typeOnly);
        if (physicalTarget !== null && currentPhysicalType !== undefined) {
          const using = postgresTemporalUsingExpression(
            column,
            currentPhysicalType,
          );
          if (using !== column) {
            alterTypeSql = `${alterTypeSql} USING ${using}`;
          }
        }
      }

      statements.push(alterTypeSql);

      if (oldColumn) {
        const oldIsNullable = oldColumn.isNullable !== false;
        const newIsNullable = !hasNotNull;

        if (oldIsNullable !== newIsNullable) {
          if (hasNotNull) {
            statements.push(
              `ALTER TABLE ${table} ALTER COLUMN ${column} SET NOT NULL`,
            );
          } else {
            statements.push(
              `ALTER TABLE ${table} ALTER COLUMN ${column} DROP NOT NULL`,
            );
          }
        }

        if (hasDefault) {
          const oldDefault = oldColumn.defaultValue;
          const newDefault = defaultValue;
          if (
            droppedDefaultBeforeAlter ||
            JSON.stringify(oldDefault) !== newDefault.replace(/^'|'$/g, '')
          ) {
            statements.push(
              `ALTER TABLE ${table} ALTER COLUMN ${column} SET DEFAULT ${defaultValue}`,
            );
          }
        } else if (
          !droppedDefaultBeforeAlter &&
          oldColumn.defaultValue !== null &&
          oldColumn.defaultValue !== undefined
        ) {
          statements.push(
            `ALTER TABLE ${table} ALTER COLUMN ${column} DROP DEFAULT`,
          );
        }
      } else {
        if (hasNotNull) {
          statements.push(
            `ALTER TABLE ${table} ALTER COLUMN ${column} SET NOT NULL`,
          );
        }
        if (hasDefault) {
          statements.push(
            `ALTER TABLE ${table} ALTER COLUMN ${column} SET DEFAULT ${defaultValue}`,
          );
        }
      }

      if (checkConstraint) {
        const constraintName = `chk_${tableName}_${columnName}`;
        statements.push(
          `ALTER TABLE ${table} ADD CONSTRAINT ${constraintName} CHECK (${checkConstraint})`,
        );
      }

      return statements;
    }
    default:
      return `ALTER TABLE ${table} MODIFY COLUMN ${column} ${columnDef}`;
  }
}

export function generateDropForeignKeySQL(
  tableName: string,
  constraintName: string,
  dbType: 'mysql' | 'postgres',
): string {
  const table = quoteIdentifier(tableName, dbType);
  const constraint = quoteIdentifier(constraintName, dbType);

  switch (dbType) {
    case 'mysql':
      return `ALTER TABLE ${table} DROP FOREIGN KEY ${constraint}`;
    case 'postgres':
      return `ALTER TABLE ${table} DROP CONSTRAINT ${constraint}`;
    default:
      return `ALTER TABLE ${table} DROP FOREIGN KEY ${constraint}`;
  }
}

export function generateDropIndexSQL(
  tableName: string,
  indexName: string,
  dbType: 'mysql' | 'postgres',
): string {
  const table = quoteIdentifier(tableName, dbType);
  const index = quoteIdentifier(indexName, dbType);

  switch (dbType) {
    case 'mysql':
      return `ALTER TABLE ${table} DROP INDEX ${index}`;
    case 'postgres':
      return `DROP INDEX IF EXISTS ${index}`;
    default:
      return `ALTER TABLE ${table} DROP INDEX ${index}`;
  }
}

export function generateDropUniqueSQL(
  tableName: string,
  constraintName: string,
  dbType: 'mysql' | 'postgres',
): string {
  const table = quoteIdentifier(tableName, dbType);
  const constraint = quoteIdentifier(constraintName, dbType);

  switch (dbType) {
    case 'postgres':
      return `ALTER TABLE ${table} DROP CONSTRAINT ${constraint}`;
    case 'mysql':
    default:
      return `ALTER TABLE ${table} DROP INDEX ${constraint}`;
  }
}

export function generateAddIndexSQL(
  tableName: string,
  indexName: string,
  columns: string[],
  dbType: 'mysql' | 'postgres',
): string {
  const table = quoteIdentifier(tableName, dbType);
  const index = quoteIdentifier(indexName, dbType);
  const cols = columns.map((c) => quoteIdentifier(c, dbType)).join(', ');

  switch (dbType) {
    case 'mysql':
      return `ALTER TABLE ${table} ADD INDEX ${index} (${cols})`;
    case 'postgres':
      return `CREATE INDEX ${index} ON ${table} (${cols})`;
    default:
      return `ALTER TABLE ${table} ADD INDEX ${index} (${cols})`;
  }
}

export function getForeignKeyConstraintsQuery(
  tableName: string,
  columnName: string,
  dbType: 'mysql' | 'postgres',
): { query: string; bindings: any[] } {
  switch (dbType) {
    case 'mysql':
      return {
        query: `
          SELECT CONSTRAINT_NAME
          FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
          WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = ?
          AND COLUMN_NAME = ?
          AND REFERENCED_TABLE_NAME IS NOT NULL
          ORDER BY CONSTRAINT_NAME
        `,
        bindings: [tableName, columnName],
      };
    case 'postgres':
      return {
        query: `
          SELECT con.conname AS constraint_name
          FROM pg_constraint con
          INNER JOIN pg_class rel ON rel.oid = con.conrelid
          INNER JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
          INNER JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = ANY(con.conkey)
          WHERE nsp.nspname = current_schema()
          AND rel.relname = ?
          AND att.attname = ?
          AND con.contype = 'f'
          ORDER BY con.conname
        `,
        bindings: [tableName, columnName],
      };
    default:
      return {
        query: `
          SELECT CONSTRAINT_NAME
          FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
          WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = ?
          AND COLUMN_NAME = ?
          AND REFERENCED_TABLE_NAME IS NOT NULL
          ORDER BY CONSTRAINT_NAME
        `,
        bindings: [tableName, columnName],
      };
  }
}

export function getAllForeignKeyConstraintsReferencingTableQuery(
  tableName: string,
  dbType: 'mysql' | 'postgres',
): { query: string; bindings: any[] } {
  switch (dbType) {
    case 'mysql':
      return {
        query: `
          SELECT
            TABLE_NAME,
            COLUMN_NAME,
            CONSTRAINT_NAME,
            REFERENCED_TABLE_NAME,
            REFERENCED_COLUMN_NAME
          FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
          WHERE TABLE_SCHEMA = DATABASE()
          AND REFERENCED_TABLE_NAME = ?
          AND REFERENCED_COLUMN_NAME IS NOT NULL
          ORDER BY TABLE_NAME, CONSTRAINT_NAME
        `,
        bindings: [tableName],
      };
    case 'postgres':
      return {
        query: `
          SELECT
            rel.relname AS table_name,
            att.attname AS column_name,
            con.conname AS constraint_name,
            rrel.relname AS referenced_table_name,
            ratt.attname AS referenced_column_name
          FROM pg_constraint con
          INNER JOIN pg_class rel ON rel.oid = con.conrelid
          INNER JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
          INNER JOIN pg_class rrel ON rrel.oid = con.confrelid
          INNER JOIN pg_namespace rnsp ON rnsp.oid = rrel.relnamespace
          INNER JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = ANY(con.conkey)
          INNER JOIN pg_attribute ratt ON ratt.attrelid = con.confrelid AND ratt.attnum = ANY(con.confkey)
          WHERE nsp.nspname = current_schema()
          AND rnsp.nspname = current_schema()
          AND rrel.relname = ?
          AND con.contype = 'f'
          ORDER BY rel.relname, con.conname
        `,
        bindings: [tableName],
      };
    default:
      return {
        query: `
          SELECT
            TABLE_NAME,
            COLUMN_NAME,
            CONSTRAINT_NAME,
            REFERENCED_TABLE_NAME,
            REFERENCED_COLUMN_NAME
          FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
          WHERE TABLE_SCHEMA = DATABASE()
          AND REFERENCED_TABLE_NAME = ?
          AND REFERENCED_COLUMN_NAME IS NOT NULL
          ORDER BY TABLE_NAME, CONSTRAINT_NAME
        `,
        bindings: [tableName],
      };
  }
}

export function generateDropColumnSQL(
  tableName: string,
  columnName: string,
  dbType: 'mysql' | 'postgres',
): string {
  const table = quoteIdentifier(tableName, dbType);
  const column = quoteIdentifier(columnName, dbType);

  switch (dbType) {
    case 'mysql':
      return `ALTER TABLE ${table} DROP COLUMN ${column}`;
    case 'postgres':
      return `ALTER TABLE ${table} DROP COLUMN IF EXISTS ${column}`;
    default:
      return `ALTER TABLE ${table} DROP COLUMN IF EXISTS ${column}`;
  }
}
