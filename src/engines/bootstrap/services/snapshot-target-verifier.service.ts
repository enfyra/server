import type { QueryBuilderService } from '@enfyra/kernel';
import type { Knex } from 'knex';
import type { Db } from 'mongodb';
import type { BootstrapSchemaOperation } from '../types';
import {
  buildMongoFullIndexSpecs,
  buildMongoValidationSchema,
  MONGO_VALIDATION_ACTION,
  MONGO_VALIDATION_LEVEL,
} from '../../mongo';
import {
  readPgForeignKeys,
  readPgPrimaryKeyColumns,
} from '../../knex/utils/pg-catalog-introspection.util';
import {
  buildSqlForeignKeyContracts,
  buildSqlJunctionTableContractFromRelation,
} from '../../knex/utils/sql-physical-schema-contract';
import {
  compareSchemas,
  getCurrentDatabaseSchema,
  loadAllCurrentDatabaseSchemas,
  type SqlCatalogSnapshot,
} from '../../knex/utils/provision/schema-comparison';
import { parseSnapshotToSchema } from '../../knex/utils/provision/schema-parser';
import { getSqlJunctionPhysicalNames } from '../../../modules/table-management/utils/sql-junction-naming.util';
import type { DataMigrationService } from './data-migration.service';
import type { MetadataMigrationService } from './metadata-migration.service';
import { BootstrapDefinitionService } from './bootstrap-definition.service';

type SqlForeignKeyState = {
  columnName: string;
  constraintName: string;
  targetTable: string;
  targetColumn: string;
  onDelete: string;
};

export class SnapshotTargetVerifierService {
  private readonly queryBuilderService: QueryBuilderService;
  private readonly metadataMigrationService: MetadataMigrationService;
  private readonly dataMigrationService: DataMigrationService;
  private readonly bootstrapDefinitionService: BootstrapDefinitionService;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    metadataMigrationService: MetadataMigrationService;
    dataMigrationService: DataMigrationService;
    bootstrapDefinitionService?: BootstrapDefinitionService;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.metadataMigrationService = deps.metadataMigrationService;
    this.dataMigrationService = deps.dataMigrationService;
    this.bootstrapDefinitionService =
      deps.bootstrapDefinitionService ?? new BootstrapDefinitionService();
  }

  async assertSchemaTargetState(): Promise<void> {
    await this.metadataMigrationService.assertSnapshotTargetStateAfterHealing();

    const snapshot = this.loadSnapshot();
    const operations =
      this.metadataMigrationService.getExecutionPlan().operations;
    const errors = this.queryBuilderService.isMongoDb()
      ? await this.collectMongoErrors(snapshot, operations)
      : await this.collectSqlErrors(snapshot, operations);

    if (errors.length > 0) {
      throw new Error(
        `Snapshot physical target attestation failed:\n- ${errors.join('\n- ')}`,
      );
    }
  }

  async assertDataTargetState(): Promise<void> {
    await this.dataMigrationService.assertTargetState();
  }

  private loadSnapshot(): Record<string, any> {
    return this.bootstrapDefinitionService.getSnapshot();
  }

  private async collectSqlErrors(
    snapshot: Record<string, any>,
    operations: readonly BootstrapSchemaOperation[],
  ): Promise<string[]> {
    const knex = this.queryBuilderService.getKnex();
    const catalog = await loadAllCurrentDatabaseSchemas(knex);
    const errors: string[] = [];

    for (const schema of parseSnapshotToSchema(snapshot)) {
      const exists = catalog
        ? catalog.tables.has(schema.tableName)
        : await knex.schema.hasTable(schema.tableName);
      if (!exists) {
        errors.push(`physical table ${schema.tableName} is missing`);
        continue;
      }

      const current =
        catalog?.schemas.get(schema.tableName) ??
        (await getCurrentDatabaseSchema(knex, schema.tableName));
      const diff = compareSchemas(schema, current, knex.client.config.client);
      for (const column of diff.columnsToAdd) {
        errors.push(
          `physical column ${schema.tableName}.${column.name} is missing`,
        );
      }
      for (const { column, changes } of diff.columnsToModify) {
        const currentColumn = current.columns.find(
          (candidate) => candidate.name === column.name,
        );
        const targetChanges = changes.filter(
          (change) =>
            change !== 'type' ||
            column.type !== 'simple-json' ||
            !currentColumn ||
            !/text/i.test(currentColumn.type),
        );
        if (targetChanges.length === 0) continue;
        errors.push(
          `physical column ${schema.tableName}.${column.name} differs on ${targetChanges.join(', ')}`,
        );
      }
      for (const columns of diff.uniquesToAdd) {
        errors.push(
          `physical unique ${schema.tableName}(${columns.join(', ')}) is missing`,
        );
      }
      for (const columns of diff.indexesToAdd) {
        errors.push(
          `physical index ${schema.tableName}(${columns.join(', ')}) is missing`,
        );
      }
      await this.collectSqlForeignKeyErrors(
        knex,
        schema.tableName,
        schema.definition,
        current.columns,
        errors,
        catalog,
      );
    }

    await this.collectSqlJunctionErrors(knex, snapshot, errors, catalog);
    await this.collectSqlLegacyErrors(knex, operations, errors, catalog);
    return errors;
  }

  private async collectSqlForeignKeyErrors(
    knex: Knex,
    tableName: string,
    table: Record<string, any>,
    columns: Array<{ name: string; isNullable: boolean }>,
    errors: string[],
    catalog: SqlCatalogSnapshot | null = null,
  ): Promise<void> {
    const expected = buildSqlForeignKeyContracts(
      tableName,
      table.relations ?? [],
    );
    const actual = catalog
      ? (catalog.foreignKeys.get(tableName) ?? [])
      : await this.readSqlForeignKeys(knex, tableName);

    for (const target of expected) {
      const matches = actual.filter(
        (foreignKey) => foreignKey.columnName === target.columnName,
      );
      if (matches.length === 0) {
        errors.push(
          `physical foreign key ${tableName}.${target.columnName} is missing`,
        );
        continue;
      }
      if (matches.length > 1) {
        errors.push(
          `physical foreign key ${tableName}.${target.columnName} has duplicate constraints (${matches.map((m) => m.constraintName).join(', ')})`,
        );
        continue;
      }
      const current = matches[0]!;
      const differences: string[] = [];
      if (current.targetTable !== target.targetTable) {
        differences.push('targetTable');
      }
      if (current.targetColumn !== target.targetColumn) {
        differences.push('targetColumn');
      }
      if (current.onDelete.toUpperCase() !== target.onDelete.toUpperCase()) {
        differences.push('onDelete');
      }
      const relation = (table.relations ?? []).find(
        (candidate: any) => candidate.propertyName === target.propertyName,
      );
      if (
        relation?.constraintName &&
        current.constraintName !== relation.constraintName
      ) {
        differences.push('constraintName');
      }
      const column = columns.find(
        (candidate) => candidate.name === target.columnName,
      );
      if (column && column.isNullable !== target.nullable) {
        differences.push('nullable');
      }
      if (differences.length > 0) {
        errors.push(
          `physical foreign key ${tableName}.${target.columnName} differs on ${differences.join(', ')}`,
        );
      }
    }
  }

  private async collectSqlJunctionErrors(
    knex: Knex,
    snapshot: Record<string, any>,
    errors: string[],
    catalog: SqlCatalogSnapshot | null = null,
  ): Promise<void> {
    const visited = new Set<string>();
    const generatedInverseKeys = new Set<string>();
    for (const [sourceTable, table] of Object.entries(snapshot)) {
      for (const relation of (table as any).relations ?? []) {
        const relationKey = `${sourceTable}.${relation.propertyName}`;
        if (generatedInverseKeys.has(relationKey)) continue;
        if (relation.inversePropertyName) {
          generatedInverseKeys.add(
            `${relation.targetTable}.${relation.inversePropertyName}`,
          );
        }
        if (relation.type !== 'many-to-many' || relation.mappedBy) continue;
        const junction = getSqlJunctionPhysicalNames({
          sourceTable,
          propertyName: relation.propertyName,
          targetTable: relation.targetTable,
        });
        const contract = buildSqlJunctionTableContractFromRelation(
          sourceTable,
          { ...relation, ...junction } as any,
        );
        if (!contract || visited.has(contract.tableName)) continue;
        visited.add(contract.tableName);

        const exists = catalog
          ? catalog.tables.has(contract.tableName)
          : await knex.schema.hasTable(contract.tableName);
        if (!exists) {
          errors.push(
            `physical junction table ${contract.tableName} is missing`,
          );
          continue;
        }
        const knownColumns = catalog?.allColumnNames.get(contract.tableName);
        for (const column of [contract.sourceColumn, contract.targetColumn]) {
          const hasCol = catalog
            ? (knownColumns?.has(column) ?? false)
            : await knex.schema.hasColumn(contract.tableName, column);
          if (!hasCol) {
            errors.push(
              `physical junction column ${contract.tableName}.${column} is missing`,
            );
          }
        }
        const primaryColumns = catalog
          ? (catalog.primaryKeys.get(contract.tableName) ?? [])
          : await this.readSqlPrimaryKeyColumns(knex, contract.tableName);
        if (
          this.groupKey(primaryColumns) !==
          this.groupKey([contract.sourceColumn, contract.targetColumn])
        ) {
          errors.push(
            `physical junction primary key ${contract.tableName} differs from ${contract.sourceColumn}, ${contract.targetColumn}`,
          );
        }
        const foreignKeys = catalog
          ? (catalog.foreignKeys.get(contract.tableName) ?? [])
          : await this.readSqlForeignKeys(knex, contract.tableName);
        for (const target of [
          {
            columnName: contract.sourceColumn,
            targetTable: contract.sourceTable,
          },
          {
            columnName: contract.targetColumn,
            targetTable: contract.targetTable,
          },
        ]) {
          const matches = foreignKeys.filter(
            (foreignKey) => foreignKey.columnName === target.columnName,
          );
          if (matches.length > 1) {
            errors.push(
              `physical junction foreign key ${contract.tableName}.${target.columnName} has duplicate constraints (${matches.map((m) => m.constraintName).join(', ')})`,
            );
            continue;
          }
          const current = matches[0];
          if (
            !current ||
            current.targetTable !== target.targetTable ||
            current.targetColumn !== 'id' ||
            current.onDelete.toUpperCase() !== 'CASCADE'
          ) {
            errors.push(
              `physical junction foreign key ${contract.tableName}.${target.columnName} differs from target`,
            );
          }
        }
      }
    }
  }

  private async collectSqlLegacyErrors(
    knex: Knex,
    operations: readonly BootstrapSchemaOperation[],
    errors: string[],
    catalog: SqlCatalogSnapshot | null = null,
  ): Promise<void> {
    const hasTable = async (tableName: string) =>
      catalog ? catalog.tables.has(tableName) : knex.schema.hasTable(tableName);
    const hasColumn = async (tableName: string, columnName: string) =>
      catalog
        ? (catalog.allColumnNames.get(tableName)?.has(columnName) ?? false)
        : knex.schema.hasColumn(tableName, columnName);
    const legacyTables = new Set<string>();
    for (const operation of operations) {
      if (
        operation.kind === 'drop-table' ||
        operation.kind === 'drop-physical-table'
      ) {
        legacyTables.add(operation.tableName);
      } else if (
        operation.kind === 'rename-core-table' ||
        operation.kind === 'rename-table' ||
        operation.kind === 'rename-physical-table'
      ) {
        legacyTables.add(operation.rename.from);
      }
    }
    for (const tableName of legacyTables) {
      if (tableName && (await hasTable(tableName))) {
        errors.push(`legacy physical table ${tableName} still exists`);
      }
    }

    for (const operation of operations) {
      if (operation.kind === 'remove-column') {
        if (await hasColumn(operation.tableName, operation.columnName)) {
          errors.push(
            `legacy physical column ${operation.tableName}.${operation.columnName} still exists`,
          );
        }
      } else if (operation.kind === 'modify-column') {
        const { tableName, modification } = operation;
        if (
          modification.from.name !== modification.to.name &&
          (await hasColumn(tableName, modification.from.name))
        ) {
          errors.push(
            `legacy physical column ${tableName}.${modification.from.name} still exists`,
          );
        }
      } else if (operation.kind === 'remove-relation') {
        const field = `${operation.propertyName}Id`;
        if (await hasColumn(operation.tableName, field)) {
          errors.push(
            `legacy relation column ${operation.tableName}.${field} still exists`,
          );
        }
      } else if (operation.kind === 'modify-relation') {
        const { tableName, modification } = operation;
        const oldField =
          modification.from.foreignKeyColumn ??
          `${modification.from.propertyName}Id`;
        const newField =
          modification.to.foreignKeyColumn ??
          `${modification.to.propertyName}Id`;
        if (
          oldField !== newField &&
          (await hasColumn(tableName, oldField))
        ) {
          errors.push(
            `legacy relation column ${tableName}.${oldField} still exists`,
          );
        }
        const oldJunction = modification.from.junctionTableName;
        const newJunction = modification.to.junctionTableName;
        if (
          oldJunction &&
          oldJunction !== newJunction &&
          (await hasTable(oldJunction))
        ) {
          errors.push(
            `legacy physical junction table ${oldJunction} still exists`,
          );
        }
      }
    }
  }

  private async collectMongoErrors(
    snapshot: Record<string, any>,
    operations: readonly BootstrapSchemaOperation[],
  ): Promise<string[]> {
    const db = this.queryBuilderService.getMongoDb();
    const errors: string[] = [];

    for (const [collectionName, table] of Object.entries(snapshot)) {
      if (!(await this.mongoCollectionExists(db, collectionName))) {
        errors.push(`physical collection ${collectionName} is missing`);
        continue;
      }
      const definition = await db
        .listCollections({ name: collectionName })
        .next();
      const options = (definition as any)?.options ?? {};
      const expectedValidator = {
        $jsonSchema: buildMongoValidationSchema((table as any).columns ?? []),
      };
      if (
        this.canonical(options.validator ?? {}) !==
        this.canonical(expectedValidator)
      ) {
        errors.push(`physical collection ${collectionName} validator differs`);
      }
      // MongoDB's own default when an option is absent is 'strict'/'error', so an
      // unset value is a real difference from our contract rather than a match.
      if (options.validationLevel !== MONGO_VALIDATION_LEVEL) {
        errors.push(
          `physical collection ${collectionName} validationLevel differs`,
        );
      }
      if (options.validationAction !== MONGO_VALIDATION_ACTION) {
        errors.push(
          `physical collection ${collectionName} validationAction differs`,
        );
      }
      const expected = buildMongoFullIndexSpecs({
        collectionName,
        columns: (table as any).columns ?? [],
        uniques: (table as any).uniques ?? [],
        indexes: (table as any).indexes ?? [],
        relations: (table as any).relations ?? [],
      });
      const current = await db
        .collection(collectionName)
        .listIndexes()
        .toArray();
      this.collectMongoIndexErrors(collectionName, expected, current, errors);
    }

    await this.collectMongoJunctionErrors(db, snapshot, errors);
    await this.collectMongoLegacyErrors(db, snapshot, operations, errors);
    return errors;
  }

  private collectMongoIndexErrors(
    collectionName: string,
    expected: Array<{ name: string; keys: Record<string, any>; options?: any }>,
    current: any[],
    errors: string[],
  ): void {
    for (const target of expected) {
      const actual = current.find((index) => index.name === target.name);
      if (!actual) {
        errors.push(
          `physical index ${collectionName}.${target.name} is missing`,
        );
        continue;
      }
      const targetOptions = target.options ?? {};
      const differences: string[] = [];
      if (this.canonical(actual.key ?? {}) !== this.canonical(target.keys)) {
        differences.push('keys');
      }
      if (Boolean(actual.unique) !== Boolean(targetOptions.unique)) {
        differences.push('unique');
      }
      if (Boolean(actual.sparse) !== Boolean(targetOptions.sparse)) {
        differences.push('sparse');
      }
      if (
        (actual.expireAfterSeconds ?? null) !==
        (targetOptions.expireAfterSeconds ?? null)
      ) {
        differences.push('expireAfterSeconds');
      }
      if (
        this.canonical(actual.partialFilterExpression ?? null) !==
        this.canonical(targetOptions.partialFilterExpression ?? null)
      ) {
        differences.push('partialFilterExpression');
      }
      if (differences.length > 0) {
        errors.push(
          `physical index ${collectionName}.${target.name} differs on ${differences.join(', ')}`,
        );
      }
    }
  }

  private async collectMongoJunctionErrors(
    db: Db,
    snapshot: Record<string, any>,
    errors: string[],
  ): Promise<void> {
    const visited = new Set<string>();
    const generatedInverseKeys = new Set<string>();
    for (const [sourceTable, table] of Object.entries(snapshot)) {
      for (const relation of (table as any).relations ?? []) {
        const relationKey = `${sourceTable}.${relation.propertyName}`;
        if (generatedInverseKeys.has(relationKey)) continue;
        if (relation.inversePropertyName) {
          generatedInverseKeys.add(
            `${relation.targetTable}.${relation.inversePropertyName}`,
          );
        }
        if (relation.type !== 'many-to-many' || relation.mappedBy) continue;
        const {
          junctionTableName: tableName,
          junctionSourceColumn: sourceColumn,
          junctionTargetColumn: targetColumn,
        } = getSqlJunctionPhysicalNames({
          sourceTable,
          propertyName: relation.propertyName,
          targetTable: relation.targetTable,
        });
        if (visited.has(tableName)) continue;
        visited.add(tableName);

        if (!(await this.mongoCollectionExists(db, tableName))) {
          errors.push(`physical junction collection ${tableName} is missing`);
          continue;
        }
        const current = await db.collection(tableName).listIndexes().toArray();
        this.collectMongoIndexErrors(
          tableName,
          [
            {
              name: `${tableName}_src_tgt_uq`,
              keys: { [sourceColumn]: 1, [targetColumn]: 1 },
              options: { unique: true },
            },
            {
              name: `${tableName}_tgt_idx`,
              keys: { [targetColumn]: 1 },
              options: {},
            },
          ],
          current,
          errors,
        );
      }
    }
  }

  private async collectMongoLegacyErrors(
    db: Db,
    snapshot: Record<string, any>,
    operations: readonly BootstrapSchemaOperation[],
    errors: string[],
  ): Promise<void> {
    const legacyCollections = new Set<string>();
    for (const operation of operations) {
      if (
        operation.kind === 'drop-table' ||
        operation.kind === 'drop-physical-table'
      ) {
        legacyCollections.add(operation.tableName);
      } else if (
        operation.kind === 'rename-core-table' ||
        operation.kind === 'rename-table' ||
        operation.kind === 'rename-physical-table'
      ) {
        legacyCollections.add(operation.rename.from);
      }
    }
    for (const collectionName of legacyCollections) {
      if (
        collectionName &&
        (await this.mongoCollectionExists(db, collectionName))
      ) {
        errors.push(
          `legacy physical collection ${collectionName} still exists`,
        );
      }
    }

    for (const operation of operations) {
      if (
        operation.kind !== 'remove-column' &&
        operation.kind !== 'modify-column' &&
        operation.kind !== 'remove-relation' &&
        operation.kind !== 'modify-relation'
      ) {
        continue;
      }
      const collectionName = operation.tableName;
      if (!(await this.mongoCollectionExists(db, collectionName))) continue;
      const currentFields = new Set<string>([
        ...((snapshot[collectionName]?.columns ?? []).map(
          (column: any) => column.name,
        ) as string[]),
        ...((snapshot[collectionName]?.relations ?? []).map(
          (relation: any) => relation.propertyName,
        ) as string[]),
      ]);
      let field: string | null = null;
      if (operation.kind === 'remove-column') {
        field = operation.columnName;
      } else if (operation.kind === 'modify-column') {
        const { modification } = operation;
        if (
          modification.from.name !== modification.to.name &&
          !currentFields.has(modification.from.name)
        ) {
          field = modification.from.name;
        }
      } else if (operation.kind === 'remove-relation') {
        if (!currentFields.has(operation.propertyName)) {
          field = operation.propertyName;
        }
      } else if (operation.kind === 'modify-relation') {
        const { modification } = operation;
        if (
          modification.from.propertyName !== modification.to.propertyName &&
          !currentFields.has(modification.from.propertyName)
        ) {
          field = modification.from.propertyName;
        }
      }
      if (!field || currentFields.has(field)) continue;
      const count = await db
        .collection(collectionName)
        .countDocuments({ [field]: { $exists: true } });
      if (count > 0) {
        errors.push(
          `legacy field ${collectionName}.${field} still exists in ${count} document(s)`,
        );
      }
    }
  }

  private async readSqlForeignKeys(
    knex: Knex,
    tableName: string,
  ): Promise<SqlForeignKeyState[]> {
    const dbType = String(knex.client.config.client).toLowerCase();
    if (dbType.includes('pg') || dbType.includes('postgres')) {
      return readPgForeignKeys(knex, tableName);
    }
    const result = await knex.raw(
      `
        SELECT kcu.CONSTRAINT_NAME AS constraintName,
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
          AND kcu.TABLE_NAME = ?
          AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
        ORDER BY kcu.CONSTRAINT_NAME
      `,
      [tableName],
    );
    return result[0] ?? [];
  }

  private async readSqlPrimaryKeyColumns(
    knex: Knex,
    tableName: string,
  ): Promise<string[]> {
    const dbType = String(knex.client.config.client).toLowerCase();
    if (dbType.includes('pg') || dbType.includes('postgres')) {
      return (await readPgPrimaryKeyColumns(knex, tableName)).map(
        (row) => row.columnName,
      );
    }
    const result = await knex.raw(
      `
        SELECT COLUMN_NAME AS columnName
        FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = ?
          AND CONSTRAINT_NAME = 'PRIMARY'
        ORDER BY ORDINAL_POSITION
      `,
      [tableName],
    );
    return (result[0] ?? []).map((row: any) => row.columnName);
  }

  private async mongoCollectionExists(
    db: Db,
    collectionName: string,
  ): Promise<boolean> {
    const collections = await db
      .listCollections({ name: collectionName })
      .toArray();
    return collections.length > 0;
  }

  private groupKey(columns: string[]): string {
    return columns.map((column) => column.toLowerCase()).join('|');
  }

  private canonical(value: any): string {
    if (Array.isArray(value)) {
      return `[${value.map((entry) => this.canonical(entry)).join(',')}]`;
    }
    if (value && typeof value === 'object') {
      return `{${Object.keys(value)
        .sort()
        .map((key) => `${JSON.stringify(key)}:${this.canonical(value[key])}`)
        .join(',')}}`;
    }
    return JSON.stringify(value);
  }
}
