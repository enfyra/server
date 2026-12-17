import { Logger } from '../../../shared/logger';
import { KnexService } from '../knex.service';
import { MetadataCacheService } from '../../cache';
import {
  QueryBuilderService,
} from '@enfyra/kernel';
import { analyzeRelationChanges } from '../utils/migration/relation-changes';
import type { SqlSchemaDiffOptions } from '../types/sql-schema-diff.types';
import {
  generateSQLFromDiff,
  generateBatchSQL,
  executeBatchSQL,
  JournalContext,
} from '../utils/migration/sql-diff-generator';
import {
  buildSqlIndexContracts,
  buildSqlUniqueContracts,
  getSqlRelationForeignKeyColumn,
  resolveSqlPhysicalColumns,
} from '../utils/sql-physical-schema-contract';

export class SqlSchemaDiffService {
  private readonly logger = new Logger(SqlSchemaDiffService.name);
  private readonly knexService: KnexService;
  private readonly metadataCacheService: MetadataCacheService;
  private readonly queryBuilderService: QueryBuilderService;

  constructor(deps: {
    knexService: KnexService;
    metadataCacheService: MetadataCacheService;
    queryBuilderService: QueryBuilderService;
  }) {
    this.knexService = deps.knexService;
    this.metadataCacheService = deps.metadataCacheService;
    this.queryBuilderService = deps.queryBuilderService;
  }

  async generateSchemaDiff(
    oldMetadata: any,
    newMetadata: any,
    options?: SqlSchemaDiffOptions,
  ): Promise<any> {
    const diff: any = {
      table: {
        create: null,
        update: null,
        delete: false,
      },
      columns: {
        create: [],
        update: [],
        delete: [],
        rename: [],
      },
      relations: {
        create: [],
        update: [],
        delete: [],
        rename: [],
      },
      constraints: {
        uniques: {
          create: [],
          update: [],
          delete: [],
        },
        indexes: {
          create: [],
          update: [],
          delete: [],
        },
      },
    };
    if (oldMetadata.name !== newMetadata.name) {
      diff.table.update = {
        oldName: oldMetadata.name,
        newName: newMetadata.name,
      };
    }
    this.analyzeColumnChanges(
      oldMetadata.columns || [],
      newMetadata.columns || [],
      diff,
    );
    const knex = this.knexService.getKnex();
    await analyzeRelationChanges(
      knex,
      oldMetadata.relations || [],
      newMetadata.relations || [],
      diff,
      newMetadata.name,
      oldMetadata.columns || [],
      newMetadata.columns || [],
      this.metadataCacheService,
      options,
    );
    this.analyzeConstraintChanges(oldMetadata, newMetadata, diff);
    diff.constraintNames = {
      uniques: Object.fromEntries(
        buildSqlUniqueContracts(newMetadata.name, newMetadata).map(
          (contract) => [JSON.stringify(contract.physicalColumns), contract.name],
        ),
      ),
      indexes: Object.fromEntries(
        buildSqlIndexContracts(newMetadata.name, newMetadata).map(
          (contract) => [JSON.stringify(contract.physicalColumns), contract.name],
        ),
      ),
    };
    return diff;
  }

  analyzeColumnChanges(oldColumns: any[], newColumns: any[], diff: any): void {
    const oldColMap = new Map(
      oldColumns
        .filter((c) => c.id != null)
        .map((c) => [String(c.id), c]),
    );
    const newColMap = new Map(
      newColumns
        .filter((c) => c.id != null)
        .map((c) => [String(c.id), c]),
    );
    const oldColNameMap = new Map(oldColumns.map((c) => [c.name, c]));
    for (const newCol of newColumns) {
      if (newCol.id == null) {
        const existsByName = oldColNameMap.has(newCol.name);
        if (existsByName) {
          continue;
        }
        diff.columns.create.push(newCol);
        continue;
      }
      const hasInOld = oldColMap.has(String(newCol.id));
      const existsByName = oldColNameMap.has(newCol.name);
      if (!hasInOld) {
        if (existsByName && this.isSystemColumn(newCol.name)) {
          continue;
        }
        if (existsByName) {
          continue;
        }
        diff.columns.create.push(newCol);
      }
    }
    for (const oldCol of oldColumns) {
      if (oldCol.id == null) {
        continue;
      }
      const newCol = newColMap.get(String(oldCol.id));
      if (!newCol) {
        if (this.isSystemColumn(oldCol.name)) {
        } else {
          diff.columns.delete.push(oldCol);
        }
      } else {
        if (
          oldCol.id &&
          newCol.id &&
          String(oldCol.id) === String(newCol.id) &&
          oldCol.name !== newCol.name
        ) {
          diff.columns.rename.push({
            oldName: oldCol.name,
            newName: newCol.name,
            column: newCol,
          });
        }
        if (this.hasColumnChanged(oldCol, newCol)) {
          diff.columns.update.push({
            oldColumn: oldCol,
            newColumn: newCol,
          });
        }
      }
    }
  }

  analyzeConstraintChanges(
    oldMetadata: any,
    newMetadata: any,
    diff: any,
  ): void {
    const oldUniques = oldMetadata.uniques || [];
    const newUniques = newMetadata.uniques || [];

    const oldRelationFkMap = new Map<string, string>();
    const newRelationFkMap = new Map<string, string>();
    for (const rel of oldMetadata.relations || []) {
      if (['many-to-one', 'one-to-one'].includes(rel.type) && !this.isInverseRelation(rel)) {
        const fkCol = getSqlRelationForeignKeyColumn(rel);
        oldRelationFkMap.set(rel.propertyName, fkCol);
      }
    }
    for (const rel of newMetadata.relations || []) {
      if (['many-to-one', 'one-to-one'].includes(rel.type) && !this.isInverseRelation(rel)) {
        const fkCol = getSqlRelationForeignKeyColumn(rel);
        newRelationFkMap.set(rel.propertyName, fkCol);
      }
    }

    const columnRenames: Map<string, string> = new Map();
    for (const rename of diff.columns.rename || []) {
      columnRenames.set(rename.oldName, rename.newName);
    }

    const propertyNameRenames: Map<string, string> = new Map();
    const fkColumnRenames: Map<string, string> = new Map();
    const oldRelMap = new Map<string, any>(
      (oldMetadata.relations || []).map((r: any) => [String(r.id), r]),
    );
    const newRelMap = new Map<string, any>(
      (newMetadata.relations || []).map((r: any) => [String(r.id), r]),
    );

    for (const [relId, newRel] of newRelMap) {
      const oldRel = oldRelMap.get(String(relId));
      if (
        oldRel &&
        oldRel.propertyName !== newRel.propertyName &&
        !this.isInverseRelation(oldRel) &&
        !this.isInverseRelation(newRel)
      ) {
        propertyNameRenames.set(oldRel.propertyName, newRel.propertyName);
        const oldFk =
          oldRelationFkMap.get(oldRel.propertyName) ||
          getSqlRelationForeignKeyColumn(oldRel);
        const newFk =
          newRelationFkMap.get(newRel.propertyName) ||
          getSqlRelationForeignKeyColumn(newRel);
        if (oldFk !== newFk) {
          fkColumnRenames.set(oldFk, newFk);
        }
      }
    }

    for (const [oldFk, newFk] of fkColumnRenames) {
      columnRenames.set(oldFk, newFk);
    }

    if (columnRenames.size > 0 || propertyNameRenames.size > 0) {
      const baseUniques = Array.isArray(newMetadata.uniques)
        ? newMetadata.uniques
        : oldUniques;
      const baseIndexes = Array.isArray(newMetadata.indexes)
        ? newMetadata.indexes
        : oldMetadata.indexes || [];

      const updatedUniquesByColumn = this.updateConstraintColumns(
        baseUniques,
        columnRenames,
      );
      const updatedIndexesByColumn = this.updateConstraintColumns(
        baseIndexes,
        columnRenames,
      );

      const updatedUniquesByProperty = this.updateConstraintColumns(
        updatedUniquesByColumn,
        propertyNameRenames,
      );
      const updatedIndexesByProperty = this.updateConstraintColumns(
        updatedIndexesByColumn,
        propertyNameRenames,
      );

      const finalUniques = this.filterLogicalConstraintsToKnownFields(
        newMetadata,
        updatedUniquesByProperty,
      );
      const finalIndexes = this.filterLogicalConstraintsToKnownFields(
        newMetadata,
        updatedIndexesByProperty,
      );
      const finalPhysicalUniques = buildSqlUniqueContracts(
        newMetadata.name,
        { ...newMetadata, uniques: finalUniques },
      ).map((unique) => unique.physicalColumns);

      if (JSON.stringify(finalUniques) !== JSON.stringify(oldUniques)) {
        diff.constraints.uniques.update = finalPhysicalUniques;
        diff.metadataUpdate = diff.metadataUpdate || {};
        diff.metadataUpdate.uniques = finalUniques;
      }

      if (
        JSON.stringify(finalIndexes) !==
        JSON.stringify(oldMetadata.indexes || [])
      ) {
        diff.constraints.indexes.update = finalIndexes;
        diff.metadataUpdate = diff.metadataUpdate || {};
        diff.metadataUpdate.indexes = finalIndexes;
      }
    } else if (!this.arraysEqual(oldUniques, newUniques)) {
      const oldPhysicalUniques = buildSqlUniqueContracts(
        oldMetadata.name,
        oldMetadata,
      ).map((unique) => unique.physicalColumns);
      const newPhysicalUniques = buildSqlUniqueContracts(
        newMetadata.name,
        newMetadata,
      ).map((unique) => unique.physicalColumns);
      const oldUniqueKeys = new Set(
        oldPhysicalUniques.map((columns) => this.indexKey(columns)),
      );
      const newUniqueKeys = new Set(
        newPhysicalUniques.map((columns) => this.indexKey(columns)),
      );
      const toDelete = oldPhysicalUniques.filter(
        (columns) =>
          columns.length > 0 && !newUniqueKeys.has(this.indexKey(columns)),
      );
      const toCreate = newPhysicalUniques.filter(
        (columns) =>
          columns.length > 0 && !oldUniqueKeys.has(this.indexKey(columns)),
      );
      if (toDelete.length > 0) {
        diff.constraints.uniques.delete = toDelete;
      }
      if (toCreate.length > 0) {
        diff.constraints.uniques.create = toCreate;
      }
    }

    const oldIndexes = this.filterIndexesToKnownColumns(
      oldMetadata,
      [
        ...buildSqlIndexContracts(oldMetadata.name, oldMetadata).map(
          (index) => index.physicalColumns,
        ),
        ...this.getLegacySqlAutoIndexes(oldMetadata),
      ],
    );
    const newIndexes = this.filterIndexesToKnownColumns(
      newMetadata,
      buildSqlIndexContracts(newMetadata.name, newMetadata).map(
        (index) => index.physicalColumns,
      ),
    );
    const oldIndexKeys = new Set(
      oldIndexes.map((cols: string[]) => this.indexKey(cols)),
    );
    const newIndexKeys = new Set(
      newIndexes.map((cols: string[]) => this.indexKey(cols)),
    );
    const toDelete = oldIndexes.filter(
      (cols: string[]) =>
        cols.length > 0 && !newIndexKeys.has(this.indexKey(cols)),
    );
    const toCreate = newIndexes.filter(
      (cols: string[]) =>
        cols.length > 0 && !oldIndexKeys.has(this.indexKey(cols)),
    );
    if (toDelete.length > 0) {
      diff.constraints.indexes.delete = toDelete;
    }
    if (toCreate.length > 0) {
      diff.constraints.indexes.create = toCreate;
    }
  }

  private isInverseRelation(rel: any): boolean {
    return Boolean(rel?.mappedBy || rel?.mappedById);
  }

  private getLegacySqlAutoIndexes(metadata: any): string[][] {
    const relations = metadata.relations || [];
    const uniqueGroups = buildSqlUniqueContracts(metadata.name, metadata)
      .map(unique => unique.physicalColumns);
    const legacyIndexes: string[][] = [];

    for (const index of metadata.indexes || []) {
      const logicalColumns = Array.isArray(index) ? index : index?.value;
      if (!Array.isArray(logicalColumns) || logicalColumns.length === 0) {
        continue;
      }
      const physicalColumns = resolveSqlPhysicalColumns(
        logicalColumns,
        relations,
      );
      if (
        physicalColumns.includes('id')
        || !uniqueGroups.some(unique => unique.length >= physicalColumns.length &&
          physicalColumns.every((column, position) => unique[position] === column))
      ) {
        continue;
      }
      legacyIndexes.push([...physicalColumns, 'id']);
    }

    for (const column of metadata.columns || []) {
      const name = typeof column?.name === 'string' ? column.name : '';
      if (!name || name === 'id' || !name.endsWith('Id')) continue;
      legacyIndexes.push([name, 'id']);
    }

    return [...new Map(legacyIndexes.map((columns) => [this.indexKey(columns), columns])).values()];
  }

  private filterIndexesToKnownColumns(metadata: any, indexes: string[][]): string[][] {
    const knownColumns = this.getKnownPhysicalColumns(metadata);
    return indexes.filter((cols) => cols.every((col) => knownColumns.has(col)));
  }

  private filterLogicalConstraintsToKnownFields(
    metadata: any,
    constraints: any[],
  ): string[][] {
    if (!Array.isArray(constraints)) return [];
    const known = this.getKnownLogicalFields(metadata);
    return constraints
      .map((entry) => (Array.isArray(entry) ? entry : entry?.value))
      .filter(
        (cols): cols is string[] =>
          Array.isArray(cols) &&
          cols.length > 0 &&
          cols.every((col) => known.has(col)),
      );
  }

  private getKnownLogicalFields(metadata: any): Set<string> {
    const known = this.getKnownPhysicalColumns(metadata);
    for (const rel of metadata.relations || []) {
      if (rel?.propertyName && !this.isInverseRelation(rel)) {
        known.add(rel.propertyName);
      }
    }
    return known;
  }

  private getKnownPhysicalColumns(metadata: any): Set<string> {
    const known = new Set(['id', 'createdAt', 'updatedAt']);
    for (const col of metadata.columns || []) {
      if (col?.name) known.add(col.name);
    }
    for (const rel of metadata.relations || []) {
      if (
        ['many-to-one', 'one-to-one'].includes(rel.type) &&
        !this.isInverseRelation(rel)
      ) {
        known.add(getSqlRelationForeignKeyColumn(rel));
      }
    }
    return known;
  }

  hasColumnChanged(oldCol: any, newCol: any): boolean {
    return (
      oldCol.type !== newCol.type ||
      oldCol.isNullable !== newCol.isNullable ||
      oldCol.isGenerated !== newCol.isGenerated ||
      JSON.stringify(oldCol.defaultValue) !==
        JSON.stringify(newCol.defaultValue) ||
      JSON.stringify(oldCol.options) !== JSON.stringify(newCol.options)
    );
  }

  normalizeIndexColumns(idx: any): string[] {
    if (Array.isArray(idx)) return idx;
    if (idx && Array.isArray(idx.value)) return idx.value;
    return [];
  }

  indexKey(cols: string[]): string {
    return cols.slice().sort().join(',');
  }

  arraysEqual(arr1: any[], arr2: any[]): boolean {
    if (arr1.length !== arr2.length) {
      return false;
    }
    const sorted1 = [...arr1].sort();
    const sorted2 = [...arr2].sort();
    for (let i = 0; i < sorted1.length; i++) {
      if (Array.isArray(sorted1[i]) && Array.isArray(sorted2[i])) {
        if (!this.arraysEqual(sorted1[i], sorted2[i])) {
          return false;
        }
      } else {
        if (sorted1[i] !== sorted2[i]) {
          return false;
        }
      }
    }
    return true;
  }

  updateConstraintColumns(
    constraints: any[],
    columnRenames: Map<string, string>,
  ): any[] {
    if (!constraints || constraints.length === 0) return constraints;

    return constraints.map((constraint) => {
      if (Array.isArray(constraint)) {
        return constraint.map((col) => columnRenames.get(col) || col);
      }
      return constraint;
    });
  }

  isSystemColumn(columnName: string): boolean {
    const systemColumns = ['id', 'createdAt', 'updatedAt'];
    return systemColumns.includes(columnName);
  }

  async executeSchemaDiff(
    tableName: string,
    diff: any,
    trx?: any,
    journal?: JournalContext,
  ): Promise<string> {
    const knex = this.knexService.getKnex();
    const dbType = this.queryBuilderService.getDatabaseType() as
      | 'mysql'
      | 'postgres';
    const sqlStatements = await generateSQLFromDiff(
      knex,
      tableName,
      diff,
      dbType,
      this.metadataCacheService,
    );
    const batchSQL = generateBatchSQL(sqlStatements);
    await executeBatchSQL(knex, batchSQL, dbType, trx, journal);
    return batchSQL;
  }
}
