import { Logger } from '../../../shared/logger';
import { QueryBuilderService, getForeignKeyColumnName } from '@enfyra/kernel';
import { MetadataCacheService } from '../../../engines/cache';
import { TCreateTableBody } from '../types/table-handler.types';
import {
  getRelationMappedByProperty,
  getRelationTargetTableId,
  relationTargetTableMapKey,
} from '../utils/relation-target-id.util';
import { getSqlJunctionPhysicalNames } from '../utils/sql-junction-naming.util';
import {
  normalizeColumnOptionsValue,
  normalizeEnumOptionsValue,
} from '../../../shared/utils/json-field-normalizer.util';
export class SqlTableMetadataBuilderService {
  private readonly logger = new Logger(SqlTableMetadataBuilderService.name);
  private readonly queryBuilderService: QueryBuilderService;
  private readonly metadataCacheService: MetadataCacheService;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    metadataCacheService: MetadataCacheService;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.metadataCacheService = deps.metadataCacheService;
  }

  async getFullTableMetadataInTransaction(
    trx: any,
    tableId: string | number,
  ): Promise<any> {
    const table = await trx('enfyra_table').where({ id: tableId }).first();
    if (!table) return null;
    if (table.uniques && typeof table.uniques === 'string') {
      try {
        table.uniques = JSON.parse(table.uniques);
      } catch (e: any) {
        table.uniques = [];
      }
    }
    if (table.indexes && typeof table.indexes === 'string') {
      try {
        table.indexes = JSON.parse(table.indexes);
      } catch (e: any) {
        table.indexes = [];
      }
    }
    table.columns = await trx('enfyra_column').where({ tableId }).select('*');
    for (const col of table.columns) {
      if (col.defaultValue && typeof col.defaultValue === 'string') {
        try {
          col.defaultValue = JSON.parse(col.defaultValue);
        } catch (e: any) {}
      }
      if (col.options && typeof col.options === 'string') {
        col.options =
          col.type === 'enum'
            ? normalizeEnumOptionsValue(col.options)
            : normalizeColumnOptionsValue(col.options);
      }
    }
    const relations = await trx('enfyra_relation')
      .where({ 'enfyra_relation.sourceTableId': tableId })
      .leftJoin(
        'enfyra_table',
        'enfyra_relation.targetTableId',
        'enfyra_table.id',
      )
      .select('enfyra_relation.*', 'enfyra_table.name as targetTableName');
    for (const rel of relations) {
      rel.sourceTableName = table.name;
      if (!rel.targetTableName && rel.targetTableId) {
        const targetTable = await trx('enfyra_table')
          .where({ id: rel.targetTableId })
          .first();
        if (targetTable) {
          rel.targetTableName = targetTable.name;
        } else {
          this.logger.error(
            `Relation ${rel.propertyName} (${rel.type}) has invalid targetTableId: ${rel.targetTableId} - table not found`,
          );
        }
      }
      if (
        ['many-to-one', 'one-to-one'].includes(rel.type) &&
        !rel.mappedBy &&
        !rel.mappedById
      ) {
        if (!rel.targetTableName) {
          throw new Error(
            `Relation '${rel.propertyName}' (${rel.type}) from table '${table.name}' has invalid targetTableId: ${rel.targetTableId}. Target table not found.`,
          );
        }
        rel.foreignKeyColumn =
          rel.foreignKeyColumn || getForeignKeyColumnName(rel.propertyName);
        rel.referencedColumn = rel.referencedColumn || 'id';
      }
    }
    table.relations = relations;
    return table;
  }

  constructAfterMetadata(
    exists: any,
    body: TCreateTableBody,
    oldMetadata: any,
    targetTablesMap: Map<string, string>,
  ): any {
    const metadata: any = {
      name: body.name ?? exists.name,
      uniques: body.uniques ?? oldMetadata?.uniques,
      indexes: body.indexes ?? oldMetadata?.indexes,
    };

    const ignoredFkColumns = this.getInverseRelationFkColumnNames(
      body.relations ?? oldMetadata?.relations ?? [],
      oldMetadata?.relations ?? [],
    );

    metadata.columns = (body.columns ?? oldMetadata?.columns ?? [])
      .filter((col: any) => !ignoredFkColumns.has(col.name))
      .map((col: any) => {
        const colId = col.id ?? col._id;
        const oldCol =
          colId == null
            ? undefined
            : oldMetadata?.columns?.find((existing: any) => {
                const existingId = existing.id ?? existing._id;
                return (
                  existingId != null && String(existingId) === String(colId)
                );
              });
        return {
          id: col.id,
          name: col.name,
          type: col.type,
          isPrimary: col.isPrimary || false,
          isGenerated: col.isGenerated || false,
          isNullable: col.isNullable ?? true,
          isSystem: col.isSystem || false,
          isUpdatable: col.isUpdatable ?? true,
          isPublished: col.isPublished ?? true,
          isUnique: col.isUnique ?? oldCol?.isUnique ?? false,
          isEncrypted:
            col.id || col._id
              ? (oldCol?.isEncrypted ?? false)
              : (col.isEncrypted ?? false),
          defaultValue: col.defaultValue ?? null,
          tableId: exists.id,
        };
      });

    metadata.relations = (body.relations ?? oldMetadata?.relations ?? []).map(
      (rel: any) => {
        const oldRel = oldMetadata?.relations?.find(
          (r: any) => r.id === rel.id,
        );
        const targetTableId = getRelationTargetTableId(rel);
        const targetTableName =
          targetTablesMap.get(relationTargetTableMapKey(targetTableId)) ??
          oldRel?.targetTableName ??
          '';
        const mappedByProperty = getRelationMappedByProperty(rel);
        const relation: any = {
          id: rel.id,
          propertyName: rel.propertyName,
          type: rel.type,
          targetTableId,
          targetTableName,
          sourceTableName: exists.name,
          mappedBy: mappedByProperty,
          mappedById: rel.mappedById ?? oldRel?.mappedById ?? null,
          isNullable: rel.isNullable ?? true,
          isSystem: rel.isSystem || false,
          isUpdatable: rel.isUpdatable ?? true,
          isPublished: rel.isPublished ?? true,
        };

        if (
          ['many-to-one', 'one-to-one'].includes(rel.type) &&
          !rel.mappedBy &&
          !rel.mappedById &&
          !oldRel?.mappedById
        ) {
          relation.foreignKeyColumn =
            oldRel?.foreignKeyColumn ||
            rel.foreignKeyColumn ||
            getForeignKeyColumnName(rel.propertyName);
          relation.referencedColumn =
            oldRel?.referencedColumn || rel.referencedColumn || 'id';
          relation.constraintName =
            oldRel?.constraintName || rel.constraintName || null;
        }

        if (rel.type === 'many-to-many') {
          if (rel.id) {
            const existingRel = oldMetadata?.relations?.find(
              (r: any) => r.id === rel.id,
            );
            if (existingRel?.junctionTableName) {
              relation.junctionTableName = existingRel.junctionTableName;
              relation.junctionSourceColumn = existingRel.junctionSourceColumn;
              relation.junctionTargetColumn = existingRel.junctionTargetColumn;
            }
          }
          if (!relation.junctionTableName && targetTableName) {
            const junction = getSqlJunctionPhysicalNames({
              sourceTable: exists.name,
              propertyName: rel.propertyName,
              targetTable: targetTableName,
            });
            relation.junctionTableName = junction.junctionTableName;
            relation.junctionSourceColumn = junction.junctionSourceColumn;
            relation.junctionTargetColumn = junction.junctionTargetColumn;
          }
        }

        return relation;
      },
    );

    return metadata;
  }

  private getInverseRelationFkColumnNames(
    relations: any[],
    oldRelations: any[],
  ): Set<string> {
    const oldById = new Map(
      oldRelations.map((rel: any) => [String(rel.id), rel]),
    );
    const columns = new Set<string>();
    for (const rel of relations || []) {
      const oldRel = rel.id ? oldById.get(String(rel.id)) : null;
      const isInverse = Boolean(
        rel.mappedBy || rel.mappedById || oldRel?.mappedById,
      );
      if (!isInverse) continue;
      if (rel.foreignKeyColumn) columns.add(rel.foreignKeyColumn);
      if (rel.propertyName)
        columns.add(getForeignKeyColumnName(rel.propertyName));
      if (oldRel?.foreignKeyColumn) columns.add(oldRel.foreignKeyColumn);
      if (oldRel?.propertyName) {
        columns.add(getForeignKeyColumnName(oldRel.propertyName));
      }
    }
    return columns;
  }
}
