import type { Knex } from 'knex';
import { Logger } from '../../../../shared/logger';
import { runWithOptionalPgSavepoint } from '../pg-savepoint.util';
import {
  generateDropForeignKeySQL,
  getAllForeignKeyConstraintsReferencingTableQuery,
  getForeignKeyConstraintsQuery,
} from './sql-dialect';
const logger = new Logger('ForeignKeyOperations');
export async function dropForeignKeyIfExists(
  knex: Knex,
  tableName: string,
  columnName: string,
  dbType: 'mysql' | 'postgres',
): Promise<void> {
  const constraintNames = await findForeignKeyConstraintNames(
    knex,
    tableName,
    columnName,
    dbType,
  );
  if (constraintNames.length === 0) return;

  for (const constraintName of constraintNames) {
    try {
      logger.log(`Found FK constraint: ${constraintName}`);
      const dropSQL = generateDropForeignKeySQL(
        tableName,
        constraintName,
        dbType,
      );
      await knex.transaction(async (conn) => {
        if (dbType === 'mysql') {
          await conn.raw(`SET SESSION lock_wait_timeout = 30`);
          await conn.raw(`SET SESSION innodb_lock_wait_timeout = 30`);
        }
        try {
          await conn.raw(dropSQL);
        } catch (ddlError: any) {
          if (
            dbType === 'mysql' &&
            /lock wait timeout/i.test(String(ddlError?.message || ''))
          ) {
            try {
              const blockers = await knex.raw(
                `SELECT ml.OWNER_THREAD_ID, t.PROCESSLIST_ID, t.PROCESSLIST_COMMAND,
                        t.PROCESSLIST_TIME, t.PROCESSLIST_STATE,
                        COUNT(*) AS mdl_count,
                        GROUP_CONCAT(DISTINCT ml.OBJECT_NAME ORDER BY ml.OBJECT_NAME) AS tables_locked
                 FROM performance_schema.metadata_locks ml
                 JOIN performance_schema.threads t ON t.THREAD_ID = ml.OWNER_THREAD_ID
                 WHERE ml.OBJECT_SCHEMA = DATABASE()
                 GROUP BY ml.OWNER_THREAD_ID, t.PROCESSLIST_ID
                 ORDER BY mdl_count DESC
                 LIMIT 5`,
              );
              logger.error(
                `Top MDL-holding threads: ${JSON.stringify(blockers?.[0] ?? blockers)}`,
              );
              const lastStmt = await knex.raw(
                `SELECT h.THREAD_ID, LEFT(h.SQL_TEXT, 500) AS sql_text, h.EVENT_NAME
                 FROM performance_schema.events_statements_history h
                 WHERE h.THREAD_ID IN (
                   SELECT DISTINCT OWNER_THREAD_ID FROM performance_schema.metadata_locks
                   WHERE OBJECT_SCHEMA = DATABASE()
                 )
                 AND h.SQL_TEXT IS NOT NULL
                 ORDER BY h.THREAD_ID, h.EVENT_ID DESC
                 LIMIT 40`,
              );
              logger.error(
                `Last statements from MDL-holding threads: ${JSON.stringify(lastStmt?.[0] ?? lastStmt)}`,
              );
            } catch (diagErr: any) {
              logger.error(`Diagnostic failed: ${diagErr?.message}`);
            }
          }
          throw ddlError;
        }
      });
      logger.log(`Successfully dropped FK constraint: ${constraintName}`);
    } catch (error: any) {
      const msg = String(error?.message || '').toLowerCase();
      const errno = Number(error?.errno);
      if (
        msg.includes('check that column/key exists') ||
        msg.includes('does not exist') ||
        errno === 1091 ||
        errno === 1025
      ) {
        logger.log(
          `FK constraint ${constraintName} for ${columnName} not present, skipping: ${error.message}`,
        );
        continue;
      }
      logger.error(
        `Failed to drop FK constraint ${constraintName} for ${columnName}: ${error.message}`,
      );
      throw error;
    }
  }
}

export async function findForeignKeyConstraintNames(
  knex: Knex,
  tableName: string,
  columnName: string,
  dbType: 'mysql' | 'postgres',
): Promise<string[]> {
  try {
    const { query, bindings } = getForeignKeyConstraintsQuery(
      tableName,
      columnName,
      dbType,
    );
    const fkConstraints = await runWithOptionalPgSavepoint(knex, () =>
      knex.raw(query, bindings),
    );
    const seen = new Set<string>();
    const names: string[] = [];
    const rows =
      dbType === 'mysql'
        ? (fkConstraints?.[0] ?? [])
        : (fkConstraints?.rows ?? []);
    for (const row of rows) {
      const name =
        dbType === 'mysql' ? row?.CONSTRAINT_NAME : row?.constraint_name;
      if (name && !seen.has(name)) {
        seen.add(name);
        names.push(name);
      }
    }
    return names;
  } catch (error: any) {
    const msg = String(error?.message || '').toLowerCase();
    const errno = Number(error?.errno);
    if (
      msg.includes('check that column/key exists') ||
      msg.includes('does not exist') ||
      errno === 1091 ||
      errno === 1025
    ) {
      return [];
    }
    throw error;
  }
}

export async function findForeignKeyConstraintName(
  knex: Knex,
  tableName: string,
  columnName: string,
  dbType: 'mysql' | 'postgres',
): Promise<string | null> {
  const names = await findForeignKeyConstraintNames(
    knex,
    tableName,
    columnName,
    dbType,
  );
  return names[0] ?? null;
}

export async function dropAllForeignKeysReferencingTable(
  knex: Knex,
  targetTableName: string,
  dbType: 'mysql' | 'postgres',
): Promise<void> {
  logger.log(
    `Checking for FK constraints referencing table: ${targetTableName}`,
  );
  const { query, bindings } = getAllForeignKeyConstraintsReferencingTableQuery(
    targetTableName,
    dbType,
  );
  const fkConstraints = await knex.raw(query, bindings);
  let constraints: any[] = [];
  if (dbType === 'mysql') {
    constraints = fkConstraints[0] || [];
  } else if (dbType === 'postgres') {
    constraints = fkConstraints.rows || [];
  }
  if (constraints.length > 0) {
    logger.log(
      `Found ${constraints.length} FK constraint(s) referencing ${targetTableName}`,
    );
    const droppedKeys = new Set<string>();
    for (const fk of constraints) {
      const tableName = dbType === 'mysql' ? fk.TABLE_NAME : fk.table_name;
      const constraintName =
        dbType === 'mysql' ? fk.CONSTRAINT_NAME : fk.constraint_name;
      const columnName = dbType === 'mysql' ? fk.COLUMN_NAME : fk.column_name;
      const dedupeKey = `${tableName}\0${constraintName}`;
      if (droppedKeys.has(dedupeKey)) {
        continue;
      }
      droppedKeys.add(dedupeKey);
      logger.log(
        `   Dropping FK: ${constraintName} from ${tableName}.${columnName}`,
      );
      const dropSQL = generateDropForeignKeySQL(
        tableName,
        constraintName,
        dbType,
      );
      await knex.raw(dropSQL);
      logger.log(`  Dropped FK constraint: ${constraintName}`);
    }
  } else {
    logger.log(`No FK constraints reference ${targetTableName}`);
  }
}
