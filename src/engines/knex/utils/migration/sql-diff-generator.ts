import type { Knex } from 'knex';
import { Logger } from '../../../../shared/logger';
import { getErrorMessage } from '../../../../shared/utils/error.util';
import { generateColumnDefinition } from './sql-generator';
import { findForeignKeyConstraintNames } from './foreign-key-operations';
import { splitSqlStatements } from './sql-statement-splitter.util';
import {
  quoteIdentifier,
  generateRenameTableSQL,
  generateRenameColumnSQL,
  generateModifyColumnSQL,
  generateAddIndexSQL,
  generateDropIndexSQL,
  generateDropUniqueSQL,
  generateDropColumnSQL,
  generateDropForeignKeySQL,
} from './sql-dialect';
import { getPrimaryKeyTypeForTable } from './pk-type.util';
import { getCurrentDatabaseSchema } from '../provision/schema-comparison';
import {
  buildSqlJunctionTableContract,
  getShortSqlIdentifier,
  resolveSqlRelationOnDelete,
} from '../sql-physical-schema-contract';
import { getPostgresEnumTypeName } from '../sql-enum.util';
import {
  buildPostgresEnumColumnDefinition,
  planPostgresEnumTypeCreation,
  planPostgresEnumUpdate,
} from './postgres-enum-migration';

const logger = new Logger('SqlDiffGenerator');

/**
 * The physical type PostgreSQL currently stores for a column. A zone-less
 * `timestamp` and a `timestamptz` hold the same text but mean different things, so
 * a type change between them needs a `USING` clause that names the zone; the
 * metadata type alone cannot distinguish them.
 */
async function getPhysicalColumnType(
  knex: Knex,
  tableName: string,
  columnName: string,
): Promise<string | undefined> {
  try {
    const result = await knex.raw(
      `
      SELECT udt_name, data_type
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name = ?
        AND column_name = ?
    `,
      [tableName, columnName],
    );
    const row = result.rows?.[0];
    return row?.udt_name || row?.data_type || undefined;
  } catch (error) {
    logger.warn(
      `Cannot read physical type for ${tableName}.${columnName}: ${getErrorMessage(error)}`,
    );
    return undefined;
  }
}

function isIdempotentDDLError(err: any, dbType: string): boolean {
  const code = err?.code || err?.errno;
  const msg = String(err?.message || '').toLowerCase();
  if (dbType.includes('mysql') || dbType.includes('mariadb')) {
    const idempotentErrnos = new Set([
      1060, // Duplicate column name
      1061, // Duplicate key name
      1050, // Table already exists
      1091, // Can't DROP; doesn't exist
      1826, // Duplicate foreign key constraint
      3822, // Duplicate check constraint
      1068, // Multiple primary keys defined (already has one)
    ]);
    if (idempotentErrnos.has(Number(code))) return true;
    if (
      msg.includes('duplicate column') ||
      msg.includes('duplicate key name') ||
      msg.includes('already exists') ||
      msg.includes('check that column/key exists') ||
      msg.includes('duplicate foreign key')
    ) {
      return true;
    }
  }
  if (dbType.includes('pg') || dbType.includes('postgres')) {
    const pgCodes = new Set([
      '42701', // duplicate_column
      '42P07', // duplicate_table
      '42710', // duplicate_object (constraint/index)
      '42P16', // invalid_enfyra_table (PK already)
    ]);
    if (pgCodes.has(String(code))) return true;
  }
  return false;
}
export function generateRollbackSQL(
  statement: string,
  dbType: string,
): string | null {
  const stmt = statement.trim().replace(/;+$/, '').trim();
  if (!stmt) return null;

  const isPostgres = /pg|postgres/i.test(String(dbType ?? ''));
  const dialect: 'postgres' | 'mysql' = isPostgres ? 'postgres' : 'mysql';
  const qt = (id: string) => quoteIdentifier(id, dialect);
  const IDENT = '(?:"(?:""|[^"])*"|`(?:``|[^`])*`|[^\\s(;]+)';
  const unquoteIdent = (raw: string): string => {
    const trimmed = raw.trim();
    if (
      trimmed.startsWith('"') &&
      trimmed.endsWith('"') &&
      trimmed.length >= 2
    ) {
      return trimmed.slice(1, -1).replace(/""/g, '"');
    }
    if (
      trimmed.startsWith('`') &&
      trimmed.endsWith('`') &&
      trimmed.length >= 2
    ) {
      return trimmed.slice(1, -1).replace(/``/g, '`');
    }
    return trimmed;
  };

  if (
    new RegExp(`^ALTER\\s+TABLE\\s+${IDENT}\\s+DROP\\s+COLUMN\\b`, 'i').test(
      stmt,
    ) ||
    new RegExp(
      `^ALTER\\s+TABLE\\s+${IDENT}\\s+DROP\\s+(?:CONSTRAINT|FOREIGN\\s+KEY)\\b`,
      'i',
    ).test(stmt) ||
    /^DROP\s+INDEX\b/i.test(stmt) ||
    /(?:MODIFY|ALTER)\s+COLUMN/i.test(stmt)
  ) {
    return null;
  }

  const addColumnMatch = stmt.match(
    new RegExp(
      `^ALTER\\s+TABLE\\s+(${IDENT})\\s+ADD\\s+COLUMN\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(${IDENT})`,
      'i',
    ),
  );
  if (addColumnMatch?.[1] && addColumnMatch[2]) {
    const tableName = unquoteIdent(addColumnMatch[1]);
    const columnName = unquoteIdent(addColumnMatch[2]);
    return `ALTER TABLE ${qt(tableName)} DROP COLUMN ${qt(columnName)}`;
  }

  const addFkMatch = stmt.match(
    new RegExp(
      `^ALTER\\s+TABLE\\s+(${IDENT})\\s+ADD\\s+CONSTRAINT\\s+(${IDENT})\\s+FOREIGN\\s+KEY\\b`,
      'i',
    ),
  );
  if (addFkMatch?.[1] && addFkMatch[2]) {
    return generateDropForeignKeySQL(
      unquoteIdent(addFkMatch[1]),
      unquoteIdent(addFkMatch[2]),
      dialect,
    );
  }

  const addUniqueMatch = stmt.match(
    new RegExp(
      `^ALTER\\s+TABLE\\s+(${IDENT})\\s+ADD\\s+CONSTRAINT\\s+(${IDENT})\\s+UNIQUE\\b`,
      'i',
    ),
  );
  if (addUniqueMatch?.[1] && addUniqueMatch[2]) {
    return generateDropUniqueSQL(
      unquoteIdent(addUniqueMatch[1]),
      unquoteIdent(addUniqueMatch[2]),
      dialect,
    );
  }

  const addIndexMatch = stmt.match(
    new RegExp(
      `^ALTER\\s+TABLE\\s+(${IDENT})\\s+ADD\\s+(?:UNIQUE\\s+)?INDEX\\s+(${IDENT})`,
      'i',
    ),
  );
  if (addIndexMatch?.[1] && addIndexMatch[2]) {
    return generateDropIndexSQL(
      unquoteIdent(addIndexMatch[1]),
      unquoteIdent(addIndexMatch[2]),
      dialect,
    );
  }

  const createIndexMatch = stmt.match(
    new RegExp(
      `^CREATE\\s+(?:UNIQUE\\s+)?INDEX\\s+(?:CONCURRENTLY\\s+)?(?:IF\\s+NOT\\s+EXISTS\\s+)?(${IDENT})\\s+ON\\s+(${IDENT})`,
      'i',
    ),
  );
  if (createIndexMatch?.[1] && createIndexMatch[2]) {
    return generateDropIndexSQL(
      unquoteIdent(createIndexMatch[2]),
      unquoteIdent(createIndexMatch[1]),
      dialect,
    );
  }

  const renameColumnMatch = stmt.match(
    new RegExp(
      `^ALTER\\s+TABLE\\s+(${IDENT})\\s+RENAME\\s+COLUMN\\s+(${IDENT})\\s+TO\\s+(${IDENT})`,
      'i',
    ),
  );
  if (
    renameColumnMatch?.[1] &&
    renameColumnMatch[2] &&
    renameColumnMatch[3]
  ) {
    return generateRenameColumnSQL(
      unquoteIdent(renameColumnMatch[1]),
      unquoteIdent(renameColumnMatch[3]),
      unquoteIdent(renameColumnMatch[2]),
      dialect,
    );
  }

  const renameTableMatch = stmt.match(
    new RegExp(
      `^(?:ALTER\\s+TABLE|RENAME\\s+TABLE)\\s+(${IDENT})\\s+(?:RENAME\\s+)?TO\\s+(${IDENT})`,
      'i',
    ),
  );
  if (renameTableMatch?.[1] && renameTableMatch[2]) {
    return generateRenameTableSQL(
      unquoteIdent(renameTableMatch[2]),
      unquoteIdent(renameTableMatch[1]),
      dialect,
    );
  }

  return null;
}
export async function generateSQLFromDiff(
  knex: Knex,
  tableName: string,
  diff: any,
  dbType: 'mysql' | 'postgres',
  metadataCacheService?: any,
): Promise<string[]> {
  const sqlStatements: string[] = [];
  const qt = (id: string) => quoteIdentifier(id, dbType);
  const ensureArray = <T>(value: T | T[] | undefined | null): T[] => {
    if (!value) {
      return [];
    }
    return Array.isArray(value) ? value : [value];
  };
  const tableDiff = diff.table || {};
  const columnDiff = diff.columns || {};
  const constraintDiff = diff.constraints || {};
  const desiredConstraintName = (
    kind: 'uniques' | 'indexes',
    columns: string[],
  ): string => {
    const expected = diff.constraintNames?.[kind];
    const name = expected?.[JSON.stringify(columns)];
    if (expected && !name) {
      throw new Error(
        `Missing ${kind} contract for ${tableName}(${columns.join(', ')})`,
      );
    }
    return (
      name ||
      getShortSqlIdentifier(
        kind === 'uniques' ? 'uq' : 'idx',
        activeTableName,
        ...columns,
      )
    );
  };
  const junctionDiff = diff.junctionTables || {};
  const fkDiff = diff.foreignKeys || {};
  const crossTableOps = ensureArray(diff.crossTableOperations);
  let activeTableName = tableName;
  const plannedColumns = new Set<string>();
  const plannedUniqueGroups = new Set<string>();
  const plannedIndexGroups = new Set<string>();
  const uniqueGroupKey = (columns: string[]) => JSON.stringify(columns);
  const indexGroupKey = (columns: string[]) =>
    JSON.stringify(columns.map((column) => column.toLowerCase()));
  const canIndexColumns = async (cols: string[]): Promise<boolean> => {
    for (const col of cols) {
      if (plannedColumns.has(col)) continue;
      if (await knex.schema.hasColumn(tableName, col)) continue;
      logger.warn(
        `Skipping index on ${tableName}(${cols.join(', ')}): column '${col}' does not exist`,
      );
      return false;
    }
    return true;
  };
  const findExistingIndexNames = async (cols: string[]): Promise<string[]> => {
    try {
      const current = await getCurrentDatabaseSchema(knex, tableName);
      const expected = cols.map((column) => column.toLowerCase());
      return current.indexes
        .filter(
          (index) =>
            index.columns.length === expected.length &&
            index.columns.every(
              (column, position) => column.toLowerCase() === expected[position],
            ),
        )
        .map((index) => index.name)
        .filter(Boolean);
    } catch (error) {
      throw new Error(
        `Cannot safely plan index removal for ${tableName}(${cols.join(', ')}): ${getErrorMessage(error)}`,
      );
    }
  };
  const findExistingUniqueNames = async (cols: string[]): Promise<string[]> => {
    try {
      const current = await getCurrentDatabaseSchema(knex, tableName);
      const expected = cols.map((column) => column.toLowerCase());
      return current.uniques
        .filter(
          (unique) =>
            unique.columns.length === expected.length &&
            unique.columns.every(
              (column, position) => column.toLowerCase() === expected[position],
            ),
        )
        .map((unique) => unique.name)
        .filter(Boolean);
    } catch (error) {
      throw new Error(
        `Cannot safely plan unique removal for ${tableName}(${cols.join(', ')}): ${getErrorMessage(error)}`,
      );
    }
  };
  if (tableDiff.update) {
    sqlStatements.push(
      generateRenameTableSQL(
        tableDiff.update.oldName,
        tableDiff.update.newName,
        dbType,
      ),
    );
    activeTableName = tableDiff.update.newName;
  }
  const renamedColumns = new Set<string>();
  for (const rename of ensureArray(columnDiff.rename)) {
    sqlStatements.push(
      generateRenameColumnSQL(
        activeTableName,
        rename.oldName,
        rename.newName,
        dbType,
      ),
    );
    renamedColumns.add(rename.oldName);
    renamedColumns.add(rename.newName);
    plannedColumns.add(rename.newName);
  }
  const pendingForeignKeyCreates: string[] = [];
  const droppedFkKeys = new Set<string>();
  const pushDropFkStatements = (
    fkTable: string,
    constraintNames: string[],
  ) => {
    for (const constraintName of constraintNames) {
      const key = `${fkTable}\0${constraintName}`;
      if (droppedFkKeys.has(key)) continue;
      droppedFkKeys.add(key);
      sqlStatements.push(
        generateDropForeignKeySQL(fkTable, constraintName, dbType),
      );
    }
  };
  for (const fkRecreate of ensureArray(fkDiff.recreate)) {
    const {
      tableName: fkTableName,
      columnName,
      targetTable,
      targetColumn,
      onDelete,
    } = fkRecreate;
    const effectiveFkTable =
      fkTableName === tableName ? activeTableName : fkTableName;
    const fkName = `fk_${effectiveFkTable}_${columnName}`;
    logger.log(`Recreating FK constraint ${fkName} with onDelete: ${onDelete}`);
    const existingConstraints = await findForeignKeyConstraintNames(
      knex,
      fkTableName,
      columnName,
      dbType,
    );
    pushDropFkStatements(effectiveFkTable, existingConstraints);
    pendingForeignKeyCreates.push(
      `ALTER TABLE ${qt(effectiveFkTable)} ADD CONSTRAINT ${qt(fkName)} FOREIGN KEY (${qt(columnName)}) REFERENCES ${qt(targetTable)} (${qt(targetColumn || 'id')}) ON DELETE ${onDelete} ON UPDATE CASCADE`,
    );
  }
  for (const col of ensureArray(columnDiff.delete)) {
    if (!col.isForeignKey) continue;
    const constraintNames = await findForeignKeyConstraintNames(
      knex,
      tableName,
      col.name,
      dbType,
    );
    pushDropFkStatements(activeTableName, constraintNames);
  }
  for (const crossOp of crossTableOps) {
    if (crossOp.operation !== 'dropColumn') continue;
    const constraintNames = await findForeignKeyConstraintNames(
      knex,
      crossOp.targetTable,
      crossOp.columnName,
      dbType,
    );
    pushDropFkStatements(crossOp.targetTable, constraintNames);
  }
  for (const uniqueGroup of ensureArray(constraintDiff.uniques?.delete) || []) {
    const columns = Array.isArray(uniqueGroup)
      ? uniqueGroup
      : uniqueGroup?.value || [];
    if (columns.length === 0) continue;
    const existingConstraintNames = await findExistingUniqueNames(columns);
    for (const constraintName of existingConstraintNames) {
      sqlStatements.push(
        generateDropUniqueSQL(activeTableName, constraintName, dbType),
      );
      logger.log(
        `  Dropped UNIQUE constraint ${constraintName} (columns: ${columns.join(', ')})`,
      );
    }
  }
  for (const indexGroup of ensureArray(constraintDiff.indexes?.delete) || []) {
    const cols = Array.isArray(indexGroup)
      ? indexGroup
      : indexGroup?.value || [];
    if (cols.length === 0) continue;
    if (
      dbType === 'mysql' &&
      cols.some((col: string) => renamedColumns.has(col))
    ) {
      logger.log(
        `  Skip dropping index on renamed column(s): ${cols.join(', ')}`,
      );
      continue;
    }
    const existingIndexNames = await findExistingIndexNames(cols);
    for (const indexName of existingIndexNames) {
      sqlStatements.push(
        generateDropIndexSQL(activeTableName, indexName, dbType),
      );
      logger.log(`  Drop index ${indexName} (columns: ${cols.join(', ')})`);
    }
  }
  for (const col of ensureArray(columnDiff.delete)) {
    sqlStatements.push(
      generateDropColumnSQL(activeTableName, col.name, dbType),
    );
    if (dbType === 'postgres' && col.type === 'enum') {
      sqlStatements.push(
        `DROP TYPE IF EXISTS ${quoteIdentifier(getPostgresEnumTypeName(activeTableName, col.name), 'postgres')}`,
      );
    }
  }
  for (const col of ensureArray(columnDiff.create)) {
    plannedColumns.add(col.name);
    let columnDef: string;
    if (dbType === 'postgres' && col.type === 'enum') {
      const enumPlan = await planPostgresEnumTypeCreation(
        knex,
        activeTableName,
        col,
      );
      sqlStatements.push(...enumPlan.statements);
      columnDef = buildPostgresEnumColumnDefinition(activeTableName, col);
    } else {
      columnDef = generateColumnDefinition(col, dbType);
    }
    sqlStatements.push(
      `ALTER TABLE ${qt(activeTableName)} ADD COLUMN ${qt(col.name)} ${columnDef}`,
    );
    if (col.isForeignKey && col.foreignKeyTarget) {
      const onDelete = resolveSqlRelationOnDelete(col);
      sqlStatements.push(
        `ALTER TABLE ${qt(activeTableName)} ADD CONSTRAINT ${qt(`fk_${activeTableName}_${col.name}`)} FOREIGN KEY (${qt(col.name)}) REFERENCES ${qt(col.foreignKeyTarget)} (${qt(col.foreignKeyColumn || 'id')}) ON DELETE ${onDelete} ON UPDATE CASCADE`,
      );
    }
    if (col.isUnique) {
      const groupKey = uniqueGroupKey([col.name]);
      if (!plannedUniqueGroups.has(groupKey)) {
        plannedUniqueGroups.add(groupKey);
        const uniqueConstraintName = desiredConstraintName('uniques', [
          col.name,
        ]);
        sqlStatements.push(
          `ALTER TABLE ${qt(activeTableName)} ADD CONSTRAINT ${qt(uniqueConstraintName)} UNIQUE (${qt(col.name)})`,
        );
        logger.log(
          `  Added UNIQUE constraint on ${col.name} for one-to-one relation`,
        );
      }
    }
    if (
      !diff.constraintNames?.indexes &&
      !col.isUnique &&
      !plannedUniqueGroups.has(uniqueGroupKey([col.name])) &&
      (col.type === 'datetime' ||
        col.type === 'timestamp' ||
        col.type === 'date')
    ) {
      const idxCols = [col.name, 'id'];
      const groupKey = indexGroupKey(idxCols);
      if (!plannedIndexGroups.has(groupKey)) {
        plannedIndexGroups.add(groupKey);
        const indexName = desiredConstraintName('indexes', idxCols);
        sqlStatements.push(
          generateAddIndexSQL(
            activeTableName,
            indexName,
            idxCols,
            dbType,
          ),
        );
        logger.log(`  Added index on datetime column: ${col.name}`);
      }
    }
  }
  const processedUpdates = new Set<string>();
  for (const update of ensureArray(columnDiff.update)) {
    const colName = update.newColumn.name;
    if (processedUpdates.has(colName)) {
      logger.log(`  Skipping duplicate MODIFY for ${colName}`);
      continue;
    }
    processedUpdates.add(colName);
    if (dbType === 'postgres' && update.newColumn.type === 'enum') {
      sqlStatements.push(
        ...(await planPostgresEnumUpdate(
          knex,
          activeTableName,
          update.oldColumn,
          update.newColumn,
          tableName,
        )),
      );
      continue;
    }
    const columnDef = generateColumnDefinition(update.newColumn, dbType);
    const modifySQL = generateModifyColumnSQL(
      activeTableName,
      update.newColumn.name,
      columnDef,
      dbType,
      update.oldColumn,
      dbType === 'postgres'
        ? await getPhysicalColumnType(
            knex,
            tableName,
            update.oldColumn?.name || update.newColumn.name,
          )
        : undefined,
    );
    if (Array.isArray(modifySQL)) {
      sqlStatements.push(...modifySQL);
    } else {
      sqlStatements.push(modifySQL);
    }
  }
  for (const uniqueGroup of ensureArray(constraintDiff.uniques?.create) || []) {
    const groupKey = uniqueGroupKey(uniqueGroup);
    if (plannedUniqueGroups.has(groupKey)) continue;
    plannedUniqueGroups.add(groupKey);
    const columns = uniqueGroup.map((col: string) => qt(col)).join(', ');
    const constraintName = desiredConstraintName('uniques', uniqueGroup);
    sqlStatements.push(
      `ALTER TABLE ${qt(activeTableName)} ADD CONSTRAINT ${qt(constraintName)} UNIQUE (${columns})`,
    );
    logger.log(
      `  Added UNIQUE constraint ${constraintName} on (${uniqueGroup.join(', ')})`,
    );
  }
  for (const uniqueGroup of ensureArray(constraintDiff.uniques?.update) || []) {
    const groupKey = uniqueGroupKey(uniqueGroup);
    if (plannedUniqueGroups.has(groupKey)) continue;
    plannedUniqueGroups.add(groupKey);
    const columns = uniqueGroup.map((col: string) => qt(col)).join(', ');
    sqlStatements.push(
      `ALTER TABLE ${qt(activeTableName)} ADD UNIQUE (${columns})`,
    );
  }
  for (const indexGroup of ensureArray(constraintDiff.indexes?.create) || []) {
    const cols = Array.isArray(indexGroup)
      ? indexGroup
      : indexGroup?.value || [];
    if (cols.length === 0) continue;
    const groupKey = indexGroupKey(cols);
    if (plannedIndexGroups.has(groupKey)) continue;
    if (!(await canIndexColumns(cols))) continue;
    plannedIndexGroups.add(groupKey);
    const indexName = desiredConstraintName('indexes', cols);
    sqlStatements.push(
      generateAddIndexSQL(activeTableName, indexName, cols, dbType),
    );
    logger.log(`  Add index ${indexName} (columns: ${cols.join(', ')})`);
  }
  for (const crossOp of crossTableOps) {
    if (crossOp.operation === 'createColumn') {
      let columnDef: string;
      if (dbType === 'postgres' && crossOp.column.type === 'enum') {
        const enumPlan = await planPostgresEnumTypeCreation(
          knex,
          crossOp.targetTable,
          crossOp.column,
        );
        sqlStatements.push(...enumPlan.statements);
        columnDef = buildPostgresEnumColumnDefinition(
          crossOp.targetTable,
          crossOp.column,
        );
      } else {
        columnDef = generateColumnDefinition(crossOp.column, dbType);
      }
      sqlStatements.push(
        `ALTER TABLE ${qt(crossOp.targetTable)} ADD COLUMN ${qt(crossOp.column.name)} ${columnDef}`,
      );
      if (crossOp.column.isForeignKey) {
        const onDelete = resolveSqlRelationOnDelete(crossOp.column);
        sqlStatements.push(
          `ALTER TABLE ${qt(crossOp.targetTable)} ADD CONSTRAINT ${qt(`fk_${crossOp.targetTable}_${crossOp.column.name}`)} FOREIGN KEY (${qt(crossOp.column.name)}) REFERENCES ${qt(crossOp.column.foreignKeyTarget)} (${qt(crossOp.column.foreignKeyColumn)}) ON DELETE ${onDelete} ON UPDATE CASCADE`,
        );
      }
    } else if (crossOp.operation === 'dropColumn') {
      sqlStatements.push(
        generateDropColumnSQL(crossOp.targetTable, crossOp.columnName, dbType),
      );
    } else if (crossOp.operation === 'renameColumn') {
      sqlStatements.push(
        generateRenameColumnSQL(
          crossOp.targetTable,
          crossOp.oldColumnName,
          crossOp.newColumnName,
          dbType,
        ),
      );
    }
  }
  for (const junctionRename of ensureArray(junctionDiff.rename)) {
    const { oldTableName, newTableName } = junctionRename;
    logger.log(`Renaming junction table: ${oldTableName} → ${newTableName}`);
    sqlStatements.push(
      generateRenameTableSQL(oldTableName, newTableName, dbType),
    );
  }
  for (const junctionCreate of ensureArray(junctionDiff.create)) {
    const {
      tableName: junctionName,
      sourceTable,
      targetTable,
      sourceColumn,
      targetColumn,
    } = junctionCreate;
    const junction = buildSqlJunctionTableContract({
      tableName: junctionName,
      sourceTable,
      targetTable,
      sourceColumn,
      targetColumn,
      sourcePropertyName:
        junctionCreate.sourcePropertyName ||
        junctionCreate.propertyName ||
        targetTable,
    });
    const tableExists = await knex.schema.hasTable(junctionName);
    if (tableExists) {
      logger.log(`  Junction table ${junctionName} already exists, skipping`);
      continue;
    }
    const sourcePkType = await getPrimaryKeyTypeForTable(
      knex,
      sourceTable,
      metadataCacheService,
    );
    const targetPkType = await getPrimaryKeyTypeForTable(
      knex,
      targetTable,
      metadataCacheService,
    );
    logger.log(
      `  Junction table ${junctionName}: Source PK type: ${sourcePkType}, Target PK type: ${targetPkType}`,
    );
    const getSourceColumnType = () => {
      if (sourcePkType === 'uuid') {
        if (dbType === 'postgres') {
          return 'UUID';
        } else {
          return 'CHAR(36)';
        }
      }
      if (dbType === 'postgres') {
        return 'INTEGER';
      } else {
        return 'INT UNSIGNED';
      }
    };
    const getTargetColumnType = () => {
      if (targetPkType === 'uuid') {
        if (dbType === 'postgres') {
          return 'UUID';
        } else {
          return 'CHAR(36)';
        }
      }
      if (dbType === 'postgres') {
        return 'INTEGER';
      } else {
        return 'INT UNSIGNED';
      }
    };
    const sourceColType = getSourceColumnType();
    const targetColType = getTargetColumnType();
    let createJunctionSQL: string;
    if (dbType === 'postgres') {
      createJunctionSQL = `
        CREATE TABLE ${qt(junctionName)} (
          ${qt(sourceColumn)} ${sourceColType} NOT NULL,
          ${qt(targetColumn)} ${targetColType} NOT NULL,
          PRIMARY KEY (${qt(junction.sourceColumn)}, ${qt(junction.targetColumn)}),
          FOREIGN KEY (${qt(junction.sourceColumn)}) REFERENCES ${qt(junction.sourceTable)} (${qt('id')}) ON DELETE ${junction.onDelete} ON UPDATE ${junction.onUpdate},
          FOREIGN KEY (${qt(junction.targetColumn)}) REFERENCES ${qt(junction.targetTable)} (${qt('id')}) ON DELETE ${junction.onDelete} ON UPDATE ${junction.onUpdate}
        )
      `
        .trim()
        .replace(/\s+/g, ' ');
    } else {
      createJunctionSQL = `
        CREATE TABLE ${qt(junctionName)} (
          ${qt(sourceColumn)} ${sourceColType} NOT NULL,
          ${qt(targetColumn)} ${targetColType} NOT NULL,
          PRIMARY KEY (${qt(junction.sourceColumn)}, ${qt(junction.targetColumn)}),
          KEY ${qt(junction.sourceIndexName)} (${qt(junction.sourceColumn)}),
          KEY ${qt(junction.targetIndexName)} (${qt(junction.targetColumn)}),
          KEY ${qt(junction.reverseIndexName)} (${qt(junction.targetColumn)}, ${qt(junction.sourceColumn)}),
          FOREIGN KEY (${qt(junction.sourceColumn)}) REFERENCES ${qt(junction.sourceTable)} (${qt('id')}) ON DELETE ${junction.onDelete} ON UPDATE ${junction.onUpdate},
          FOREIGN KEY (${qt(junction.targetColumn)}) REFERENCES ${qt(junction.targetTable)} (${qt('id')}) ON DELETE ${junction.onDelete} ON UPDATE ${junction.onUpdate}
        )
      `
        .trim()
        .replace(/\s+/g, ' ');
    }
    sqlStatements.push(createJunctionSQL);
    if (dbType === 'postgres') {
      const indexSourceSQL = `CREATE INDEX ${qt(junction.sourceIndexName)} ON ${qt(junction.tableName)} (${qt(junction.sourceColumn)})`;
      const indexTargetSQL = `CREATE INDEX ${qt(junction.targetIndexName)} ON ${qt(junction.tableName)} (${qt(junction.targetColumn)})`;
      const indexReverseSQL = `CREATE INDEX ${qt(junction.reverseIndexName)} ON ${qt(junction.tableName)} (${qt(junction.targetColumn)}, ${qt(junction.sourceColumn)})`;
      sqlStatements.push(indexSourceSQL, indexTargetSQL, indexReverseSQL);
    }
  }
  for (const junctionDrop of ensureArray(junctionDiff.drop)) {
    const { tableName: junctionName } = junctionDrop;
    sqlStatements.push(`DROP TABLE IF EXISTS ${qt(junctionName)}`);
  }
  sqlStatements.push(...pendingForeignKeyCreates);
  return sqlStatements;
}
export function generateBatchSQL(sqlStatements: string[]): string {
  if (sqlStatements.length === 0) {
    return '';
  }
  const batchSQL = sqlStatements.join(';\n') + ';';
  logger.log(
    `📦 Generated batch SQL with ${sqlStatements.length} statement(s):`,
  );
  sqlStatements.forEach((sql, i) => {
    logger.log(
      `  [${i + 1}/${sqlStatements.length}] ${sql.substring(0, 80)}${sql.length > 80 ? '...' : ''}`,
    );
  });
  return batchSQL;
}
export interface JournalContext {
  uuid: string;
  markFailed: (error: string) => Promise<void>;
  executeRollback: (uuid: string) => Promise<void>;
}

export async function executeBatchSQL(
  knex: Knex,
  batchSQL: string,
  dbType?: 'mysql' | 'postgres',
  trx?: Knex.Transaction,
  journal?: JournalContext,
): Promise<void> {
  if (!batchSQL || batchSQL.trim() === '' || batchSQL.trim() === ';') {
    logger.log('No SQL to execute (empty batch)');
    return;
  }
  const detectedDbType = dbType || (knex.client.config.client as string);
  const isPostgres =
    detectedDbType.includes('pg') || detectedDbType.includes('postgres');
  if (isPostgres) {
    logger.log(`Executing batch SQL with TRANSACTION (PostgreSQL)...`);
    try {
      if (trx) {
        await trx.raw(batchSQL);
      } else {
        await knex.transaction(async (pgTrx) => {
          await pgTrx.raw(batchSQL);
        });
      }
      logger.log(`Batch SQL executed successfully (transaction committed)`);
    } catch (error) {
      logger.error(`Batch SQL execution failed (transaction rolled back)`);
      logger.error(`Error: ${getErrorMessage(error)}`);
      logger.error(
        `Failed SQL:\n${batchSQL.substring(0, 500)}${batchSQL.length > 500 ? '...' : ''}`,
      );
      throw error;
    }
  } else {
    logger.log(`Executing SQL statements individually (${detectedDbType})...`);
    logger.warn(
      `${detectedDbType.toUpperCase()} does not support transactional DDL - changes cannot be automatically rolled back`,
    );
    const statements = splitSqlStatements(batchSQL, detectedDbType);
    logger.log(`Executing ${statements.length} statement(s) individually...`);
    const executedStatements: string[] = [];
    const rollbackStatements: string[] = [];
    const ddlTimeoutSec = 30;
    try {
      for (const [i, statement] of statements.entries()) {
        logger.log(
          `  [${i + 1}/${statements.length}] Executing: ${statement.substring(0, 80)}${statement.length > 80 ? '...' : ''}`,
        );
        const isMysqlLike =
          detectedDbType.includes('mysql') ||
          detectedDbType.includes('mariadb');
        try {
          await knex.transaction(async (conn) => {
            if (isMysqlLike) {
              await conn.raw(
                `SET SESSION lock_wait_timeout = ${ddlTimeoutSec}`,
              );
              await conn.raw(
                `SET SESSION innodb_lock_wait_timeout = ${ddlTimeoutSec}`,
              );
            }
            await conn.raw(statement);
          });
          executedStatements.push(statement);
          const rollbackSQL = generateRollbackSQL(statement, detectedDbType);
          if (rollbackSQL) {
            rollbackStatements.push(rollbackSQL);
          }
        } catch (statementError: any) {
          if (isIdempotentDDLError(statementError, detectedDbType)) {
            logger.warn(
              `  [${i + 1}/${statements.length}] Skipping idempotent error: ${statementError.message}`,
            );
            continue;
          }
          logger.error(
            `Failed at statement [${i + 1}/${statements.length}]: ${statement.substring(0, 100)}`,
          );
          logger.error(`Error: ${statementError.message}`);
          if (executedStatements.length > 0) {
            logger.error(`\n${'='.repeat(80)}`);
            logger.error(`PARTIAL MIGRATION DETECTED`);
            logger.error(`${'='.repeat(80)}`);
            logger.error(
              `Successfully executed ${executedStatements.length} statement(s) before failure:`,
            );
            executedStatements.forEach((stmt, idx) => {
              logger.error(
                `  [${idx + 1}] ${stmt.substring(0, 100)}${stmt.length > 100 ? '...' : ''}`,
              );
            });

            if (journal && rollbackStatements.length > 0) {
              logger.warn(
                `Auto-rolling back ${rollbackStatements.length} statement(s) via journal ${journal.uuid}...`,
              );
              try {
                for (const rbStmt of rollbackStatements.slice().reverse()) {
                  try {
                    await knex.raw(rbStmt);
                    logger.log(`  Rollback OK: ${rbStmt.substring(0, 80)}`);
                  } catch (rbErr: any) {
                    logger.warn(
                      `  Rollback FAILED: ${rbStmt.substring(0, 80)} — ${rbErr.message}`,
                    );
                  }
                }
                logger.warn(`Auto-rollback completed for ${journal.uuid}`);
              } catch (rbUnexpected: any) {
                logger.error(
                  `Auto-rollback unexpected error: ${rbUnexpected.message}`,
                );
              }
            } else {
              logger.error(
                `\nTo rollback, execute these statements in reverse order:`,
              );
              rollbackStatements.reverse().forEach((stmt, idx) => {
                logger.error(
                  `  [${idx + 1}] ${stmt.substring(0, 100)}${stmt.length > 100 ? '...' : ''}`,
                );
              });
            }
            logger.error(`${'='.repeat(80)}\n`);
          }
          throw statementError;
        }
      }
      logger.log(`All ${statements.length} statement(s) executed successfully`);
    } catch (error: any) {
      if (journal) {
        try {
          await journal.markFailed(getErrorMessage(error));
        } catch (journalErr: any) {
          logger.warn(`Failed to update journal status: ${journalErr.message}`);
        }
      }
      logger.error(`\n${'='.repeat(80)}`);
      logger.error(`MIGRATION FAILED`);
      logger.error(`${'='.repeat(80)}`);
      logger.error(`Error: ${getErrorMessage(error)}`);
      if (executedStatements.length > 0) {
        if (journal) {
          logger.warn(
            `${executedStatements.length} statement(s) executed before failure. Auto-rollback attempted via journal.`,
          );
        } else {
          logger.error(
            `${executedStatements.length} statement(s) were executed before failure. Manual rollback may be required.`,
          );
        }
      }
      logger.error(`${'='.repeat(80)}\n`);
      throw error;
    }
  }
}
