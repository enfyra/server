import { Logger } from '../../../shared/logger';
import type { RuntimeRegistryService } from '../../cache';
import { getForeignKeyColumnName } from '@enfyra/kernel';
export class RelationTransformer {
  constructor(
    private runtimeRegistryService: RuntimeRegistryService,
    private logger: Logger,
  ) {}

  private getMetadata(): any {
    if (typeof this.runtimeRegistryService.getMetadata === 'function') {
      return this.runtimeRegistryService.getMetadata();
    }
    return this.runtimeRegistryService.requireMetadata?.();
  }

  async transformRelationsToFK(tableName: string, data: any): Promise<any> {
    if (!tableName) return data;
    const metadata = this.getMetadata();
    if (!metadata) return data;
    const tableMeta =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);
    if (!tableMeta || !tableMeta.relations) {
      return data;
    }
    const transformed = { ...data };
    const manyToManyRelations: Array<{ relationName: string; ids: any[] }> = [];
    const oneToManyRelations: Array<{ relationName: string; items: any[] }> =
      [];
    const oneToOneRelations: Array<{
      relationName: string;
      item: any;
      foreignKeyColumn: string;
      targetTable: string;
    }> = [];
    for (const relation of tableMeta.relations) {
      const relName = relation.propertyName;
      if (!(relName in transformed)) {
        continue;
      }
      const relValue = transformed[relName];
      switch (relation.type) {
        case 'many-to-one': {
          const fkColumn =
            relation.foreignKeyColumn || getForeignKeyColumnName(relName);
          const normalizedValue = Array.isArray(relValue)
            ? (relValue.find((item: any) => item != null) ??
              (relValue.includes(null) ? null : undefined))
            : relValue;
          if (normalizedValue === null) {
            transformed[fkColumn] = null;
          } else if (
            normalizedValue &&
            typeof normalizedValue === 'object' &&
            normalizedValue.id !== undefined
          ) {
            transformed[fkColumn] = normalizedValue.id;
          } else if (
            typeof normalizedValue === 'number' ||
            typeof normalizedValue === 'string'
          ) {
            transformed[fkColumn] = normalizedValue;
          } else if (!normalizedValue || typeof normalizedValue !== 'object') {
            this.logger.warn(
              `[RelationTransformer] Unexpected relation value format for ${relName}: ${typeof relValue}, value: ${JSON.stringify(relValue)}`,
            );
          }
          delete transformed[relName];
          break;
        }
        case 'one-to-one': {
          const isInverse = relation.isInverse || relation.mappedBy;
          if (isInverse) {
            delete transformed[relName];
            break;
          }
          const fkColumn =
            relation.foreignKeyColumn || getForeignKeyColumnName(relName);
          const normalizedValue = Array.isArray(relValue)
            ? (relValue.find((item: any) => item != null) ??
              (relValue.includes(null) ? null : undefined))
            : relValue;
          if (normalizedValue === null) {
            transformed[fkColumn] = null;
          } else if (normalizedValue && typeof normalizedValue === 'object') {
            if (normalizedValue.id !== undefined) {
              transformed[fkColumn] = normalizedValue.id;
            } else {
              const targetTable =
                relation.targetTableName || relation.targetTable;
              if (targetTable) {
                const cleanedItem = await this.cleanNestedRelations(
                  normalizedValue,
                  targetTable,
                  metadata,
                );
                oneToOneRelations.push({
                  relationName: relName,
                  item: cleanedItem,
                  foreignKeyColumn: fkColumn,
                  targetTable,
                });
              }
            }
          } else if (
            typeof normalizedValue === 'number' ||
            typeof normalizedValue === 'string'
          ) {
            transformed[fkColumn] = normalizedValue;
          }
          delete transformed[relName];
          break;
        }
        case 'many-to-many': {
          if (Array.isArray(relValue)) {
            const ids = relValue
              .map((item) =>
                item !== null && typeof item === 'object' && 'id' in item
                  ? item.id
                  : item,
              )
              .filter((id) => id != null);
            if (ids.length > 0) {
              manyToManyRelations.push({
                relationName: relName,
                ids,
              });
            }
          }
          delete transformed[relName];
          break;
        }
        case 'one-to-many': {
          if (Array.isArray(relValue)) {
            const targetTable =
              relation.targetTableName || relation.targetTable;
            if (targetTable) {
              const cleanedItems = await Promise.all(
                relValue.map(async (item) =>
                  this.cleanNestedRelations(item, targetTable, metadata),
                ),
              );
              oneToManyRelations.push({
                relationName: relName,
                items: cleanedItems,
              });
            } else {
              this.logger.warn(
                `O2M relation '${relName}' missing targetTableName, skipping cleaning`,
              );
            }
          }
          delete transformed[relName];
          break;
        }
      }
    }
    if (manyToManyRelations.length > 0) {
      transformed._m2mRelations = manyToManyRelations;
    }
    if (oneToManyRelations.length > 0) {
      transformed._o2mRelations = oneToManyRelations;
    }
    if (oneToOneRelations.length > 0) {
      transformed._o2oRelations = oneToOneRelations;
    }
    return transformed;
  }
  async cleanNestedRelations(
    obj: any,
    tableName: string,
    metadata: any,
    depth: number = 0,
  ): Promise<any> {
    if (depth > 10) {
      this.logger.warn(
        `Max recursion depth (10) reached for table ${tableName}`,
      );
      return obj;
    }
    if (typeof obj !== 'object' || obj === null) {
      return obj;
    }
    if (Array.isArray(obj)) {
      return Promise.all(
        obj.map((item) =>
          this.cleanNestedRelations(item, tableName, metadata, depth + 1),
        ),
      );
    }
    const tableMetadata =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);
    if (!tableMetadata?.relations) {
      return obj;
    }
    const cleanObj = { ...obj };
    for (const relation of tableMetadata.relations) {
      const relationName = relation.propertyName;
      if (!(relationName in cleanObj)) {
        continue;
      }
      const relationValue = cleanObj[relationName];
      switch (relation.type) {
        case 'many-to-one':
        case 'one-to-one': {
          if (
            relationValue &&
            typeof relationValue === 'object' &&
            'id' in relationValue &&
            relation.foreignKeyColumn
          ) {
            cleanObj[relation.foreignKeyColumn] = relationValue.id;
          } else if (relationValue === null && relation.foreignKeyColumn) {
            cleanObj[relation.foreignKeyColumn] = null;
          }
          delete cleanObj[relationName];
          break;
        }
        case 'many-to-many':
        case 'one-to-many': {
          delete cleanObj[relationName];
          break;
        }
      }
    }
    return cleanObj;
  }
}
