import { Logger } from '../../../shared/logger';
import { Knex } from 'knex';
import type { RuntimeRegistryService } from '../../cache';
import { getForeignKeyColumnName } from '@enfyra/kernel';
import { getErrorMessage } from '../../../shared/utils/error.util';

/**
 * Cascade rules:
 * - Many-to-many: sync junction table by replacing links with provided ids
 * - One-to-many: null-out removed children, update FK for existing ids, insert new children
 * - Many-to-one: clear FK when null, link existing ids/values, create related row when object lacks id
 * - One-to-one (owner side): clear existing FK holder if unique constraint, then link existing id or create related entity
 *
 * Supports recursive cascade - nested relations are processed through insertWithCascade/updateWithCascade
 */
export class CascadeHandler {
  constructor(
    private knexInstance: Knex,
    private runtimeRegistryService: RuntimeRegistryService,
    private logger: Logger,
    private stripUnknownColumns?: (
      tableName: string,
      data: any,
    ) => Promise<any>,
    private stripNonUpdatableFields?: (
      tableName: string,
      data: any,
    ) => Promise<any>,
    private insertWithCascade?: (
      tableName: string,
      data: any,
      trx?: Knex | Knex.Transaction,
    ) => Promise<any>,
    private updateWithCascade?: (
      tableName: string,
      recordId: any,
      data: any,
      trx?: Knex | Knex.Transaction,
    ) => Promise<void>,
    private getPolicyContext?: () => {
      check: (
        tableName: string,
        operation: 'create' | 'update' | 'delete',
        data: any,
      ) => Promise<void>;
    } | null,
    private getFieldPermissionContext?: () => {
      check: (
        tableName: string,
        action: 'create' | 'update',
        data: any,
      ) => Promise<void>;
    } | null,
    private insertManyWithCascade?: (
      tableName: string,
      rows: any[],
      trx?: Knex | Knex.Transaction,
    ) => Promise<any[]>,
  ) {}

  private getMetadata(): any {
    if (typeof this.runtimeRegistryService.getMetadata === 'function') {
      return this.runtimeRegistryService.getMetadata();
    }
    return this.runtimeRegistryService.requireMetadata?.();
  }

  private isForeignKeyUpdatable(
    tableMetadata: any,
    foreignKeyColumn: string,
  ): boolean {
    const column = tableMetadata?.columns?.find?.(
      (col: any) => col?.name === foreignKeyColumn,
    );
    return column?.isUpdatable !== false;
  }

  private async checkPolicy(
    tableName: string,
    operation: 'create' | 'update' | 'delete',
    data: any,
  ): Promise<void> {
    const ctx = this.getPolicyContext?.();
    if (ctx) {
      await ctx.check(tableName, operation, data);
    }
  }

  private async checkFieldPermission(
    tableName: string,
    action: 'create' | 'update',
    data: any,
  ): Promise<void> {
    const ctx = this.getFieldPermissionContext?.();
    if (ctx) {
      await ctx.check(tableName, action, data);
    }
  }

  async handleCascadeRelations(
    tableName: string,
    recordId: any,
    cascadeContextMap: Map<string, any>,
    knexOrTrx?: Knex | Knex.Transaction,
  ): Promise<void> {
    const knex = knexOrTrx || this.knexInstance;
    const contextData = cascadeContextMap.get(tableName);
    if (!contextData) {
      return;
    }

    const originalRelationData = contextData.relationData || contextData;

    const metadata = this.getMetadata();
    if (!metadata) {
      cascadeContextMap.delete(tableName);
      return;
    }
    const tableMetadata =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);

    if (!tableMetadata?.relations) {
      cascadeContextMap.delete(tableName);
      return;
    }

    const relations = Array.isArray(tableMetadata.relations)
      ? tableMetadata.relations
      : Object.values(tableMetadata.relations || {});

    if (relations.length === 0) {
      cascadeContextMap.delete(tableName);
      return;
    }

    const isUpdate = contextData.operation === 'update';

    for (const relation of relations) {
      const relName = relation.propertyName;

      if (!(relName in originalRelationData)) {
        continue;
      }

      const relValue = originalRelationData[relName];

      if (relation.type === 'many-to-one') {
        const foreignKeyColumn =
          relation.foreignKeyColumn || getForeignKeyColumnName(relName);
        let targetTableName = relation.targetTableName || relation.targetTable;

        if (!targetTableName) {
          targetTableName = await this.resolveTargetTableName(
            relName,
            tableName,
          );
        }

        if (!foreignKeyColumn) {
          this.logger.warn(`Missing FK column for ${relName}`);
          continue;
        }

        if (!targetTableName) {
          this.logger.warn(`Unable to resolve target table for ${relName}`);
          continue;
        }

        if (
          relValue == null ||
          typeof relValue === 'number' ||
          typeof relValue === 'string'
        ) {
          continue;
        }

        const valueObject = Array.isArray(relValue) ? relValue[0] : relValue;

        if (valueObject && typeof valueObject === 'object') {
          if (valueObject.id != null) {
            continue;
          }

          if (
            isUpdate &&
            !this.isForeignKeyUpdatable(tableMetadata, foreignKeyColumn)
          ) {
            continue;
          }

          const newId = await this.insertRecordAndGetId(
            targetTableName,
            valueObject,
            knex,
          );
          if (newId == null) {
            this.logger.warn(`Failed to capture new ${relName} id`);
            continue;
          }

          await knex(tableName)
            .where('id', recordId)
            .update({ [foreignKeyColumn]: newId });
          continue;
        }

        this.logger.warn(`Unsupported value for ${relName}`);
        continue;
      }

      if (relation.type === 'one-to-one') {
        const isInverseUnlink = isUpdate && relation.isInverse && relValue === null;
        if (!isInverseUnlink && (!relValue || (Array.isArray(relValue) && relValue.length === 0))) {
          continue;
        }
      } else {
        if (!Array.isArray(relValue)) {
          continue;
        }
      }

      if (relation.type === 'many-to-many') {
        const junctionTable = relation.junctionTableName;
        const sourceColumn = relation.junctionSourceColumn;
        const targetColumn = relation.junctionTargetColumn;
        let targetTableName = relation.targetTableName || relation.targetTable;
        if (!targetTableName) {
          targetTableName = await this.resolveTargetTableName(
            relName,
            tableName,
          );
        }

        if (!junctionTable || !sourceColumn || !targetColumn) {
          this.logger.warn(`Missing M2M metadata`);
          continue;
        }

        if (!targetTableName) {
          this.logger.warn(`Missing target table for M2M relation ${relName}`);
          continue;
        }

        const ids: any[] = [];
        const seenTargetIds = new Set<string>();
        const pushUniqueTargetId = (value: any) => {
          if (value == null) return;
          const key = String(value);
          if (seenTargetIds.has(key)) return;
          seenTargetIds.add(key);
          ids.push(value);
        };
        for (const item of relValue) {
          if (item == null) continue;
          if (typeof item === 'object') {
            if ('id' in item && item.id != null) {
              pushUniqueTargetId(item.id);
            } else {
              const newId = await this.insertRecordAndGetId(
                targetTableName,
                item,
                knex,
              );
              if (newId != null) {
                pushUniqueTargetId(newId);
              } else {
                this.logger.warn(
                  `Failed to create related record for ${relName}`,
                );
              }
            }
          } else {
            pushUniqueTargetId(item);
          }
        }

        if (isUpdate) {
          await knex(junctionTable).where(sourceColumn, recordId).delete();
        }

        if (ids.length > 0) {
          const junctionRecords = ids.map((targetId) => ({
            [sourceColumn]: recordId,
            [targetColumn]: targetId,
          }));

          await knex(junctionTable).insert(junctionRecords);
        }
      } else if (relation.type === 'one-to-many') {
        const targetTableName =
          relation.targetTableName || relation.targetTable;
        const foreignKeyColumn = relation.foreignKeyColumn;

        if (!targetTableName || !foreignKeyColumn) {
          this.logger.warn(`Missing O2M metadata`);
          continue;
        }

        const targetMeta = this.getMetadata()?.tables?.get?.(targetTableName);
        const canUpdateFk = this.isForeignKeyUpdatable(targetMeta, foreignKeyColumn);

        const getScalarOrObjId = (item: any) => {
          if (item == null) return null;
          if (typeof item === 'object') return item.id ?? null;
          return item;
        };

        if (isUpdate && canUpdateFk) {
          const existingItems = await knex(targetTableName)
            .where(foreignKeyColumn, recordId)
            .select('id');

          const existingIds = existingItems.map((item: any) => String(item.id));
          const incomingIds = new Set<string>(
            relValue
              .map((item: any) => getScalarOrObjId(item))
              .filter((id: any) => id != null)
              .map((id: any) => String(id)),
          );

          const idsToRemove = existingIds.filter((id) => !incomingIds.has(id));

          for (const unlinkId of idsToRemove) {
            const unlinkPatch: Record<string, any> = {
              id: unlinkId,
              [foreignKeyColumn]: null,
            };
            await this.checkPolicy(targetTableName, 'update', unlinkPatch);
            await this.getFieldPermissionContext?.()?.check(
              targetTableName,
              'update',
              unlinkPatch,
            );
            if (!Object.prototype.hasOwnProperty.call(unlinkPatch, foreignKeyColumn)) {
              continue;
            }
            await knex(targetTableName)
              .where('id', unlinkId)
              .update({ [foreignKeyColumn]: null });
          }
        }

        for (const item of relValue) {
          if (item == null) continue;
          const existingItemId = getScalarOrObjId(item);
          if (existingItemId != null) {
            if (!canUpdateFk) continue;
            const linkPatch: Record<string, any> = {
              id: existingItemId,
              [foreignKeyColumn]: recordId,
            };
            await this.checkPolicy(targetTableName, 'update', linkPatch);
            await this.getFieldPermissionContext?.()?.check(
              targetTableName,
              'update',
              linkPatch,
            );
            if (!Object.prototype.hasOwnProperty.call(linkPatch, foreignKeyColumn)) {
              continue;
            }
            await knex(targetTableName)
              .where('id', existingItemId)
              .update({ [foreignKeyColumn]: recordId });
          } else if (typeof item === 'object') {
            const newItem = {
              ...item,
              [foreignKeyColumn]: recordId,
            };

            await this.insertRecordAndGetId(targetTableName, newItem, knex);
          }
        }
      } else if (relation.type === 'one-to-one') {
        const targetTableName =
          relation.targetTableName || relation.targetTable;
        const foreignKeyColumn = relation.foreignKeyColumn;
        const isInverse = relation.isInverse;

        if (!targetTableName || !foreignKeyColumn) {
          this.logger.warn(`Missing O2O metadata`);
          continue;
        }

        const targetMeta = this.getMetadata()?.tables?.get?.(targetTableName);
        const canUpdateFk = this.isForeignKeyUpdatable(targetMeta, foreignKeyColumn);

        const items = (Array.isArray(relValue) ? relValue : [relValue]).filter(
          (item: any) => item != null,
        );

        if (isInverse) {
          if (items.length === 0) {
            if (canUpdateFk) {
              const existingOwners = await knex(targetTableName)
                .where(foreignKeyColumn, recordId)
                .select('id');
              for (const owner of existingOwners) {
                const unlinkPatch: Record<string, any> = {
                  id: owner.id,
                  [foreignKeyColumn]: null,
                };
                await this.checkPolicy(targetTableName, 'update', unlinkPatch);
                await this.getFieldPermissionContext?.()?.check(
                  targetTableName,
                  'update',
                  unlinkPatch,
                );
                if (!Object.prototype.hasOwnProperty.call(unlinkPatch, foreignKeyColumn)) {
                  continue;
                }
                await knex(targetTableName)
                  .where('id', owner.id)
                  .update({ [foreignKeyColumn]: null });
              }
            }
            continue;
          }

          const resolvedOwnerIds: any[] = [];
          for (const rawItem of items) {
            const item =
              typeof rawItem === 'object' ? rawItem : { id: rawItem };
            if (!item || typeof item !== 'object') {
              continue;
            }
            let ownerId = item.id ?? null;
            if (ownerId == null) {
              ownerId = await this.insertRecordAndGetId(
                targetTableName,
                item,
                knex,
              );
            }
            if (ownerId == null) {
              this.logger.warn(
                `Unable to resolve owner id for inverse O2O ${relName}`,
              );
              continue;
            }
            resolvedOwnerIds.push(ownerId);
          }

          // Unlink previous holders BEFORE linking new owner to avoid UNIQUE constraint violation on swaps
          if (resolvedOwnerIds.length > 0 && canUpdateFk) {
            const previousOwners = await knex(targetTableName)
              .where(foreignKeyColumn, recordId)
              .whereNotIn('id', resolvedOwnerIds)
              .select('id');
            for (const prev of previousOwners) {
              const unlinkPatch: Record<string, any> = {
                id: prev.id,
                [foreignKeyColumn]: null,
              };
              await this.checkPolicy(targetTableName, 'update', unlinkPatch);
              await this.getFieldPermissionContext?.()?.check(
                targetTableName,
                'update',
                unlinkPatch,
              );
              if (!Object.prototype.hasOwnProperty.call(unlinkPatch, foreignKeyColumn)) {
                continue;
              }
              await knex(targetTableName)
                .where('id', prev.id)
                .update({ [foreignKeyColumn]: null });
            }

            for (const ownerId of resolvedOwnerIds) {
              const linkPatch: Record<string, any> = {
                id: ownerId,
                [foreignKeyColumn]: recordId,
              };
              await this.checkPolicy(targetTableName, 'update', linkPatch);
              await this.getFieldPermissionContext?.()?.check(
                targetTableName,
                'update',
                linkPatch,
              );
              if (!Object.prototype.hasOwnProperty.call(linkPatch, foreignKeyColumn)) {
                continue;
              }
              await knex(targetTableName)
                .where('id', ownerId)
                .update({ [foreignKeyColumn]: recordId });
            }
          }

          continue;
        }

        for (const item of items) {
          if (!item || typeof item !== 'object') {
            continue;
          }

          if (item.id != null) {
            continue;
          }

          if (
            isUpdate &&
            !this.isForeignKeyUpdatable(tableMetadata, foreignKeyColumn)
          ) {
            continue;
          }

          const newRelatedId = await this.insertRecordAndGetId(
            targetTableName,
            item,
            knex,
          );

          if (newRelatedId == null) {
            this.logger.warn(
              `Failed to create related entity for ${relName}`,
            );
            continue;
          }

          await knex(tableName)
            .where('id', recordId)
            .update({ [foreignKeyColumn]: newRelatedId });
        }
      }
    }

    cascadeContextMap.delete(tableName);
  }

  private async handleManyToOneBatch(
    tableName: string,
    relation: any,
    entries: Array<{ recordId: any; relationData: any }>,
    knex: Knex | Knex.Transaction,
  ): Promise<void> {
    const relName = relation.propertyName;
    const foreignKeyColumn =
      relation.foreignKeyColumn || getForeignKeyColumnName(relName);
    let targetTableName = relation.targetTableName || relation.targetTable;
    if (!targetTableName) {
      targetTableName = await this.resolveTargetTableName(relName, tableName);
    }
    if (!foreignKeyColumn || !targetTableName) return;

    const groupedUpdates = new Map<any, any[]>();
    const createRows: any[] = [];
    const createParentIds: any[] = [];

    for (const entry of entries) {
      const relValue = entry.relationData[relName];
      if (
        relValue == null ||
        typeof relValue === 'number' ||
        typeof relValue === 'string'
      ) {
        continue;
      }
      const valueObject = Array.isArray(relValue) ? relValue[0] : relValue;
      if (valueObject && typeof valueObject === 'object') {
        if (valueObject.id != null) {
          continue;
        }
        createRows.push(valueObject);
        createParentIds.push(entry.recordId);
      }
    }

    if (createRows.length > 0) {
      const createdIds = await this.insertRecordsAndGetIds(
        targetTableName,
        createRows,
        knex,
      );
      for (let index = 0; index < createdIds.length; index++) {
        const id = createdIds[index];
        if (id != null) {
          this.pushGroupedUpdate(groupedUpdates, id, createParentIds[index]);
        }
      }
    }

    await this.applyParentFkUpdates(
      tableName,
      foreignKeyColumn,
      groupedUpdates,
      knex,
    );
  }

  private async handleManyToManyBatch(
    tableName: string,
    relation: any,
    entries: Array<{ recordId: any; relationData: any }>,
    knex: Knex | Knex.Transaction,
  ): Promise<void> {
    const relName = relation.propertyName;
    const junctionTable = relation.junctionTableName;
    const sourceColumn = relation.junctionSourceColumn;
    const targetColumn = relation.junctionTargetColumn;
    let targetTableName = relation.targetTableName || relation.targetTable;
    if (!targetTableName) {
      targetTableName = await this.resolveTargetTableName(relName, tableName);
    }
    if (!junctionTable || !sourceColumn || !targetColumn || !targetTableName) {
      return;
    }

    const sourceIds = entries.map((entry) => entry.recordId);
    await knex(junctionTable).whereIn(sourceColumn, sourceIds).delete();

    const junctionRows: any[] = [];
    const createRows: any[] = [];
    const createSourceIds: any[] = [];

    for (const entry of entries) {
      const relValue = entry.relationData[relName];
      if (!Array.isArray(relValue)) continue;
      for (const item of relValue) {
        if (item == null) continue;
        if (typeof item === 'object') {
          if (item.id != null) {
            junctionRows.push({
              [sourceColumn]: entry.recordId,
              [targetColumn]: item.id,
            });
          } else {
            createRows.push(item);
            createSourceIds.push(entry.recordId);
          }
        } else {
          junctionRows.push({
            [sourceColumn]: entry.recordId,
            [targetColumn]: item,
          });
        }
      }
    }

    if (createRows.length > 0) {
      const createdIds = await this.insertRecordsAndGetIds(
        targetTableName,
        createRows,
        knex,
      );
      for (let index = 0; index < createdIds.length; index++) {
        const id = createdIds[index];
        if (id != null) {
          junctionRows.push({
            [sourceColumn]: createSourceIds[index],
            [targetColumn]: id,
          });
        }
      }
    }

    if (junctionRows.length > 0) {
      await knex(junctionTable).insert(junctionRows);
    }
  }

  private async handleOneToManyBatch(
    relation: any,
    entries: Array<{ recordId: any; relationData: any }>,
    knex: Knex | Knex.Transaction,
  ): Promise<void> {
    const relName = relation.propertyName;
    const targetTableName = relation.targetTableName || relation.targetTable;
    const foreignKeyColumn = relation.foreignKeyColumn;
    if (!targetTableName || !foreignKeyColumn) return;

    const createRows: any[] = [];
    const existingByParent = new Map<any, any[]>();

    for (const entry of entries) {
      const relValue = entry.relationData[relName];
      if (!Array.isArray(relValue)) continue;
      for (const item of relValue) {
        if (item?.id) {
          const ids = existingByParent.get(entry.recordId) || [];
          ids.push(item.id);
          existingByParent.set(entry.recordId, ids);
        } else if (item && typeof item === 'object') {
          createRows.push({
            ...item,
            [foreignKeyColumn]: entry.recordId,
          });
        }
      }
    }

    for (const [parentId, childIds] of existingByParent) {
      if (childIds.length > 0) {
        await knex(targetTableName)
          .whereIn('id', childIds)
          .update({ [foreignKeyColumn]: parentId });
      }
    }

    if (createRows.length > 0) {
      await this.insertRecordsAndGetIds(targetTableName, createRows, knex);
    }
  }

  private async handleOneToOneBatch(
    tableName: string,
    relation: any,
    entries: Array<{ recordId: any; relationData: any }>,
    knex: Knex | Knex.Transaction,
  ): Promise<void> {
    const relName = relation.propertyName;
    const targetTableName = relation.targetTableName || relation.targetTable;
    const foreignKeyColumn = relation.foreignKeyColumn;
    if (!targetTableName || !foreignKeyColumn) return;

    const parentFkUpdates = new Map<any, any[]>();
    const inverseCreateRows: any[] = [];
    const ownerCreateRows: any[] = [];
    const ownerCreateParentIds: any[] = [];
    const inverseExistingByParent = new Map<any, any[]>();

    for (const entry of entries) {
      const rawValue = entry.relationData[relName];
      const items = (Array.isArray(rawValue) ? rawValue : [rawValue]).filter(
        (item: any) => item != null,
      );
      for (const rawItem of items) {
        const item = typeof rawItem === 'object' ? rawItem : { id: rawItem };
        if (!item || typeof item !== 'object') continue;

        if (relation.isInverse) {
          if (item.id != null) {
            const ids = inverseExistingByParent.get(entry.recordId) || [];
            ids.push(item.id);
            inverseExistingByParent.set(entry.recordId, ids);
          } else {
            inverseCreateRows.push({
              ...item,
              [foreignKeyColumn]: entry.recordId,
            });
          }
        } else if (item.id == null) {
          ownerCreateRows.push(item);
          ownerCreateParentIds.push(entry.recordId);
        }
      }
    }

    for (const [parentId, ownerIds] of inverseExistingByParent) {
      if (ownerIds.length > 0) {
        await knex(targetTableName)
          .whereIn('id', ownerIds)
          .update({ [foreignKeyColumn]: parentId });
      }
    }

    if (inverseCreateRows.length > 0) {
      await this.insertRecordsAndGetIds(
        targetTableName,
        inverseCreateRows,
        knex,
      );
    }

    if (ownerCreateRows.length > 0) {
      const createdIds = await this.insertRecordsAndGetIds(
        targetTableName,
        ownerCreateRows,
        knex,
      );
      for (let index = 0; index < createdIds.length; index++) {
        const id = createdIds[index];
        if (id != null) {
          this.pushGroupedUpdate(
            parentFkUpdates,
            id,
            ownerCreateParentIds[index],
          );
        }
      }
    }

    await this.applyParentFkUpdates(
      tableName,
      foreignKeyColumn,
      parentFkUpdates,
      knex,
    );
  }

  async handleCascadeRelationsBatch(
    tableName: string,
    entries: Array<{ recordId: any; contextData: any }>,
    cascadeContextMap: Map<string, any>,
    knexOrTrx?: Knex | Knex.Transaction,
  ): Promise<void> {
    const knex = knexOrTrx || this.knexInstance;
    const activeEntries = entries
      .map((entry) => ({
        recordId: entry.recordId,
        relationData:
          entry.contextData?.relationData || entry.contextData || {},
      }))
      .filter(
        (entry) =>
          entry.recordId != null &&
          entry.relationData &&
          typeof entry.relationData === 'object',
      );
    if (activeEntries.length === 0) {
      cascadeContextMap.delete(tableName);
      return;
    }

    const metadata = this.getMetadata();
    if (!metadata) {
      cascadeContextMap.delete(tableName);
      return;
    }
    const tableMetadata =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);

    const relations = Array.isArray(tableMetadata?.relations)
      ? tableMetadata.relations
      : Object.values(tableMetadata?.relations || {});

    if (relations.length === 0) {
      cascadeContextMap.delete(tableName);
      return;
    }

    for (const relation of relations as any[]) {
      const relName = relation.propertyName;
      const relationEntries = activeEntries.filter(
        (entry) => relName in entry.relationData,
      );
      if (relationEntries.length === 0) continue;

      if (relation.type === 'many-to-one') {
        await this.handleManyToOneBatch(
          tableName,
          relation,
          relationEntries,
          knex,
        );
      } else if (relation.type === 'many-to-many') {
        await this.handleManyToManyBatch(
          tableName,
          relation,
          relationEntries,
          knex,
        );
      } else if (relation.type === 'one-to-many') {
        await this.handleOneToManyBatch(relation, relationEntries, knex);
      } else if (relation.type === 'one-to-one') {
        await this.handleOneToOneBatch(
          tableName,
          relation,
          relationEntries,
          knex,
        );
      }
    }

    cascadeContextMap.delete(tableName);
  }

  async syncManyToManyRelations(tableName: string, data: any): Promise<void> {
    if (!data || typeof data !== 'object') return;
    if (Array.isArray(data)) {
      for (const item of data) {
        await this.syncManyToManyRelations(tableName, item);
      }
      return;
    }

    const metadata = this.getMetadata();
    if (!metadata) return;
    const tableMeta =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);

    if (!tableMeta || !tableMeta.relations) return;

    for (const relation of tableMeta.relations) {
      if (relation.type !== 'many-to-many') continue;

      const propertyName = relation.propertyName;
      if (propertyName in data) {
        delete data[propertyName];
      }
    }
  }

  private async resolveTargetTableName(
    relationName: string,
    parentTableName: string,
  ): Promise<string | null> {
    try {
      const metadata = this.getMetadata();
      if (!metadata) return null;
      const tableMeta =
        metadata.tables?.get?.(parentTableName) ||
        metadata.tablesList?.find((t: any) => t.name === parentTableName);

      const relationMeta = Array.isArray(tableMeta?.relations)
        ? tableMeta?.relations?.find(
            (rel: any) => rel.propertyName === relationName,
          )
        : Object.values(tableMeta?.relations || {}).find(
            (rel: any) => rel.propertyName === relationName,
          );

      if (relationMeta?.targetTableName || relationMeta?.targetTable) {
        return relationMeta.targetTableName || relationMeta.targetTable;
      }

      const parentTable = await this.knexInstance('enfyra_table')
        .where('name', parentTableName)
        .first('id');

      if (!parentTable?.id) {
        return null;
      }

      const relationDef = await this.knexInstance('enfyra_relation')
        .where('sourceTableId', parentTable.id)
        .where('propertyName', relationName)
        .first('targetTableId');

      if (!relationDef?.targetTableId) {
        return null;
      }

      const targetTable = await this.knexInstance('enfyra_table')
        .where('id', relationDef.targetTableId)
        .first('name');

      return targetTable?.name || null;
    } catch (error) {
      this.logger.warn(
        `[resolveTargetTableName] Failed for ${relationName} of ${parentTableName}: ${getErrorMessage(error)}`,
      );
      return null;
    }
  }

  private async insertRecordAndGetId(
    targetTableName: string,
    data: any,
    knexOrTrx?: Knex | Knex.Transaction,
  ): Promise<any> {
    if (!targetTableName || !data) return null;

    await this.checkPolicy(targetTableName, 'create', data);
    await this.checkFieldPermission(targetTableName, 'create', data);

    let newRecord = { ...data };
    delete newRecord.id;

    if (this.insertWithCascade) {
      const result = await this.insertWithCascade(
        targetTableName,
        newRecord,
        knexOrTrx,
      );
      if (result && result.id) {
        return result.id;
      }
      if (result && result._id) {
        return result._id;
      }
      if (typeof result === 'number' || typeof result === 'string') {
        return result;
      }
    }

    if (this.stripUnknownColumns) {
      newRecord = await this.stripUnknownColumns(targetTableName, newRecord);
    }

    const knex = knexOrTrx || this.knexInstance;
    const clientName = (knex?.client as any)?.config?.client || '';

    if (clientName.includes('pg')) {
      const result = await knex(targetTableName)
        .insert(newRecord)
        .returning('id');
      const inserted = Array.isArray(result) ? result[0] : result;
      if (inserted == null) return null;
      return typeof inserted === 'object'
        ? (inserted.id ?? Object.values(inserted)[0])
        : inserted;
    }

    const result = await knex(targetTableName).insert(newRecord);
    let newId = Array.isArray(result) ? result[0] : result;

    if (newId == null && newRecord.id != null) {
      newId = newRecord.id;
    }

    if (newId == null) {
      try {
        const rawResult = await knex.raw('SELECT LAST_INSERT_ID() as lastId');
        const row = rawResult?.[0]?.[0] || rawResult?.rows?.[0];
        if (row?.lastId) newId = row.lastId;
      } catch {
        const fallback = await knex(targetTableName)
          .orderBy('id', 'desc')
          .first('id');
        newId = fallback?.id;
      }
    }

    return newId ?? null;
  }

  private async insertRecordsAndGetIds(
    targetTableName: string,
    rows: any[],
    knexOrTrx?: Knex | Knex.Transaction,
  ): Promise<any[]> {
    if (rows.length === 0) return [];

    const preparedRows: any[] = [];
    for (const row of rows) {
      await this.checkPolicy(targetTableName, 'create', row);
      await this.checkFieldPermission(targetTableName, 'create', row);
      const nextRow = { ...row };
      delete nextRow.id;
      preparedRows.push(nextRow);
    }

    if (this.insertManyWithCascade) {
      return await this.insertManyWithCascade(
        targetTableName,
        preparedRows,
        knexOrTrx,
      );
    }

    const ids: any[] = [];
    for (const row of preparedRows) {
      ids.push(
        await this.insertRecordAndGetId(targetTableName, row, knexOrTrx),
      );
    }
    return ids;
  }

  private pushGroupedUpdate(
    groupedUpdates: Map<any, any[]>,
    value: any,
    recordId: any,
  ): void {
    const records = groupedUpdates.get(value) || [];
    records.push(recordId);
    groupedUpdates.set(value, records);
  }

  private async applyParentFkUpdates(
    tableName: string,
    foreignKeyColumn: string,
    groupedUpdates: Map<any, any[]>,
    knex: Knex | Knex.Transaction,
  ): Promise<void> {
    for (const [value, recordIds] of groupedUpdates) {
      if (recordIds.length === 0) continue;
      await knex(tableName)
        .whereIn('id', recordIds)
        .update({ [foreignKeyColumn]: value });
    }
  }

  private async prepareUpdateData(
    targetTableName: string,
    data: any,
  ): Promise<any> {
    if (!data || typeof data !== 'object') return data;

    let updateData = { ...data };

    if (this.stripUnknownColumns) {
      updateData = await this.stripUnknownColumns(targetTableName, updateData);
    }

    if (this.stripNonUpdatableFields) {
      updateData = await this.stripNonUpdatableFields(
        targetTableName,
        updateData,
      );
    }

    return updateData;
  }
}
