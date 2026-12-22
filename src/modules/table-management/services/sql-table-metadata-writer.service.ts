import { Logger } from '../../../shared/logger';
import { TCreateTableBody } from '../types/table-handler.types';
import { getDeletedIds } from '../utils/get-deleted-ids';
import { getForeignKeyColumnName } from '@enfyra/kernel';
import { DatabaseConfigService } from '../../../shared/services';
import { ValidationException } from '../../../domain/exceptions';
import {
  getRelationMappedByProperty,
  getRelationTargetTableId,
  hasExplicitlyClearedInversePropertyName,
  relationTargetTableMapKey,
} from '../utils/relation-target-id.util';
import { getSqlJunctionPhysicalNames } from '../utils/sql-junction-naming.util';
import { resolveSqlRelationOnDelete } from '../../../engines/knex/utils/sql-physical-schema-contract';
import { renameSqlAutoTableRoute } from './table-route-artifacts.service';
import { stringifyJsonFieldValue } from '../../../shared/utils/json-field-normalizer.util';

export class SqlTableMetadataWriterService {
  private readonly logger = new Logger(SqlTableMetadataWriterService.name);

  async writeTableMetadataUpdates(
    queryRunner: any,
    id: string | number,
    body: TCreateTableBody,
    exists: any,
    affectedTableNames: Set<string>,
    options?: { skipUnchangedPolicyMetadata?: boolean },
  ): Promise<void> {
    const uniques = body.uniques ?? exists.uniques;
    const indexes = body.indexes;
    const skipUnchangedPolicy = options?.skipUnchangedPolicyMetadata === true;
    let cachedAllowedUsersJunction: any | null | undefined;
    const resolveAllowedUsersJunction = async () => {
      if (cachedAllowedUsersJunction === undefined) {
        cachedAllowedUsersJunction =
          await this.getFieldPermissionAllowedUsersJunction(queryRunner);
      }
      return cachedAllowedUsersJunction;
    };

    await queryRunner('enfyra_table')
      .where({ id })
      .update({
        name: body.name,
        alias: body.alias,
        description: body.description,
        ...(body.uniques !== undefined && { uniques: JSON.stringify(uniques) }),
        indexes: indexes ? JSON.stringify(indexes) : exists.indexes,
        ...(body.isSingleRecord !== undefined && {
          isSingleRecord: body.isSingleRecord,
        }),
        ...(body.validateBody !== undefined && {
          validateBody: body.validateBody,
        }),
      });

    await renameSqlAutoTableRoute({
      trx: queryRunner,
      tableId: id,
      oldTableName: exists.name,
      newTableName: body.name,
    });

    if (body.columns) {
      const ignoredFkColumns = await this.getInverseRelationFkColumnNames(
        queryRunner,
        id,
        body.relations || [],
      );
      const bodyColumns = body.columns.filter(
        (col: any) => !ignoredFkColumns.has(col.name),
      );
      const existingColumns = await queryRunner('enfyra_column')
        .where({ tableId: id })
        .select('*');
      const existingColumnById = new Map<string, any>(
        (existingColumns || []).map((c: any) => [String(c.id), c]),
      );
      const deletedColumnIds = getDeletedIds(existingColumns, bodyColumns);
      if (deletedColumnIds.length > 0) {
        await queryRunner('enfyra_column')
          .whereIn('id', deletedColumnIds)
          .delete();
      }
      for (const col of bodyColumns) {
        if (
          col.name === 'id' ||
          col.name === 'createdAt' ||
          col.name === 'updatedAt'
        ) {
          continue;
        }
        const columnData = {
          name: col.name,
          type: col.type,
          isPrimary: col.isPrimary || false,
          isGenerated: col.isGenerated || false,
          isNullable: col.isNullable ?? true,
          isSystem: col.isSystem || false,
          isUpdatable: col.isUpdatable ?? true,
          isPublished: col.isPublished ?? true,
          ...(col.id ? {} : { isEncrypted: col.isEncrypted ?? false }),
          defaultValue:
            col.defaultValue !== undefined
              ? stringifyJsonFieldValue(col.defaultValue)
              : null,
          options: stringifyJsonFieldValue(col.options),
          description: col.description,
          placeholder: col.placeholder,
          metadata: stringifyJsonFieldValue(col.metadata),
          tableId: id,
        };
        let columnId: number | string;
        if (col.id) {
          const existingCol = existingColumnById.get(String(col.id));
          if (!existingCol) {
            throw new ValidationException(
              `Column id '${String(col.id)}' does not belong to table '${exists.name}'`,
              {
                code: 'SCHEMA_COLUMN_ID_NOT_OWNED',
                columnId: col.id,
                tableId: id,
              },
            );
          }
          if (!this.isSqlRecordUnchanged(existingCol, columnData)) {
            await queryRunner('enfyra_column')
              .where({ id: col.id, tableId: id })
              .update(columnData);
          }
          columnId = col.id;
        } else {
          columnId = await this.insertAndGetId(
            queryRunner,
            'enfyra_column',
            columnData,
          );
        }
        if (!skipUnchangedPolicy || (!col.id && Array.isArray((col as any).rules) && (col as any).rules.length > 0)) {
          await this.writeNestedRules(queryRunner, {
            rules: (col as any).rules,
            fkField: 'columnId',
            fkValue: columnId,
          });
        }
        if (!skipUnchangedPolicy || (!col.id && Array.isArray((col as any).fieldPermissions) && (col as any).fieldPermissions.length > 0)) {
          await this.writeNestedFieldPermissions(
            queryRunner,
            {
              permissions: (col as any).fieldPermissions,
              subjectFk: 'columnId',
              subjectFkValue: columnId,
            },
            resolveAllowedUsersJunction,
          );
        }
      }
    }

    if (body.relations) {
      const existingRelations = await queryRunner('enfyra_relation')
        .where({ sourceTableId: id })
        .select('id');
      const deletedRelationIds = getDeletedIds(
        existingRelations,
        body.relations,
      );
      if (deletedRelationIds.length > 0) {
        const inverseRelations = await queryRunner('enfyra_relation')
          .whereIn('mappedById', deletedRelationIds)
          .select('sourceTableId');
        for (const inv of inverseRelations) {
          const invTable = await queryRunner('enfyra_table')
            .where({ id: inv.sourceTableId })
            .select('name')
            .first();
          if (invTable?.name) affectedTableNames.add(invTable.name);
        }
        await queryRunner('enfyra_relation')
          .whereIn('mappedById', deletedRelationIds)
          .delete();
        await queryRunner('enfyra_relation')
          .whereIn('id', deletedRelationIds)
          .delete();
      }
      const detachedInverseOwnerIds = body.relations
        .filter(
          (relation: any) =>
            relation.id &&
            !getRelationMappedByProperty(relation) &&
            !relation.mappedById &&
            !relation.mappedByRelationId &&
            hasExplicitlyClearedInversePropertyName(relation),
        )
        .map((relation: any) => relation.id);
      if (detachedInverseOwnerIds.length > 0) {
        const detachedInverses = await queryRunner('enfyra_relation')
          .whereIn('mappedById', detachedInverseOwnerIds)
          .select('sourceTableId');
        for (const inverse of detachedInverses) {
          const inverseTable = await queryRunner('enfyra_table')
            .where({ id: inverse.sourceTableId })
            .select('name')
            .first();
          if (inverseTable?.name) affectedTableNames.add(inverseTable.name);
        }
        await queryRunner('enfyra_relation')
          .whereIn('mappedById', detachedInverseOwnerIds)
          .delete();
      }
      const targetTableIds = body.relations
        .map((rel: any) => getRelationTargetTableId(rel))
        .filter((tid: any) => tid != null);
      const targetTablesMap = new Map<string, string>();
      if (targetTableIds.length > 0) {
        const targetTables = await queryRunner('enfyra_table')
          .select('id', 'name')
          .whereIn('id', targetTableIds);
        for (const table of targetTables) {
          targetTablesMap.set(relationTargetTableMapKey(table.id), table.name);
        }
      }
      for (const rel of body.relations) {
        const targetTableId = getRelationTargetTableId(rel);
        const mappedByProperty = getRelationMappedByProperty(rel);
        const targetTableName = targetTablesMap.get(
          relationTargetTableMapKey(targetTableId),
        );
        if (targetTableName) affectedTableNames.add(targetTableName);
        const existingRel = rel.id
          ? await queryRunner('enfyra_relation')
              .where({ id: rel.id, sourceTableId: id })
              .first()
          : null;
        if (rel.id) {
          if (!existingRel) {
            throw new ValidationException(
              `Relation id '${String(rel.id)}' does not belong to table '${exists.name}'`,
              {
                code: 'SCHEMA_RELATION_ID_NOT_OWNED',
                relationId: rel.id,
                tableId: id,
              },
            );
          }
          if (existingRel.type !== rel.type) {
            throw new Error(
              `Cannot change relation type from '${existingRel.type}' to '${rel.type}' for property '${rel.propertyName}'. ` +
                `Please delete the old relation and create a new one.`,
            );
          }
        }
        let updateMappedById: number | null = null;
        let mappedByRelation: any = null;
        if (mappedByProperty) {
          mappedByRelation = await queryRunner('enfyra_relation')
            .where({
              sourceTableId: targetTableId,
              propertyName: mappedByProperty,
            })
            .select(
              'id',
              'propertyName',
              'foreignKeyColumn',
              'referencedColumn',
              'constraintName',
            )
            .first();
          updateMappedById = mappedByRelation?.id || null;
        } else if (rel.id && existingRel) {
          updateMappedById = existingRel.mappedById || null;
          if (updateMappedById) {
            mappedByRelation = await queryRunner('enfyra_relation')
              .where({ id: updateMappedById })
              .select(
                'id',
                'propertyName',
                'foreignKeyColumn',
                'referencedColumn',
                'constraintName',
              )
              .first();
          }
        }
        const relationData: any = {
          propertyName: rel.propertyName,
          type: rel.type,
          targetTableId,
          mappedById: updateMappedById,
          isNullable: rel.isNullable ?? true,
          isSystem: rel.isSystem || false,
          isUpdatable: rel.isUpdatable ?? true,
          isPublished: rel.isPublished ?? true,
          onDelete: resolveSqlRelationOnDelete(rel),
          description: rel.description,
          sourceTableId: id,
        };
        const relationOwnsForeignKey =
          (rel.type === 'many-to-one' || rel.type === 'one-to-one') &&
          !rel.mappedBy &&
          !updateMappedById;
        if (relationOwnsForeignKey) {
          relationData.foreignKeyColumn =
            existingRel?.foreignKeyColumn ||
            rel.foreignKeyColumn ||
            getForeignKeyColumnName(rel.propertyName);
          relationData.referencedColumn =
            existingRel?.referencedColumn || rel.referencedColumn || 'id';
          relationData.constraintName =
            existingRel?.constraintName || rel.constraintName || null;
        } else if (
          updateMappedById &&
          mappedByRelation &&
          rel.type !== 'many-to-many'
        ) {
          relationData.foreignKeyColumn =
            mappedByRelation.foreignKeyColumn ||
            getForeignKeyColumnName(mappedByRelation.propertyName);
          relationData.referencedColumn =
            mappedByRelation.referencedColumn || 'id';
          relationData.constraintName = mappedByRelation.constraintName || null;
        } else if (rel.type === 'many-to-one' || rel.type === 'one-to-one') {
          relationData.foreignKeyColumn = null;
          relationData.referencedColumn = null;
          relationData.constraintName = null;
        }
        if (rel.type === 'many-to-many') {
          if (!targetTableName) {
            throw new Error(`Target table with ID ${targetTableId} not found`);
          }
          if (rel.id) {
            if (existingRel && existingRel.junctionTableName) {
              relationData.junctionTableName = existingRel.junctionTableName;
              relationData.junctionSourceColumn =
                existingRel.junctionSourceColumn;
              relationData.junctionTargetColumn =
                existingRel.junctionTargetColumn;
            } else {
              const junction = getSqlJunctionPhysicalNames({
                sourceTable: exists.name,
                propertyName: rel.propertyName,
                targetTable: targetTableName,
              });
              relationData.junctionTableName = junction.junctionTableName;
              relationData.junctionSourceColumn = junction.junctionSourceColumn;
              relationData.junctionTargetColumn = junction.junctionTargetColumn;
            }
          } else if (updateMappedById) {
            const owningRel = await queryRunner('enfyra_relation')
              .where({ id: updateMappedById })
              .first();
            if (owningRel?.junctionTableName) {
              relationData.junctionTableName = owningRel.junctionTableName;
              relationData.junctionSourceColumn =
                owningRel.junctionTargetColumn;
              relationData.junctionTargetColumn =
                owningRel.junctionSourceColumn;
            }
          } else {
            const junction = getSqlJunctionPhysicalNames({
              sourceTable: exists.name,
              propertyName: rel.propertyName,
              targetTable: targetTablesMap.get(
                relationTargetTableMapKey(targetTableId),
              )!,
            });
            relationData.junctionTableName = junction.junctionTableName;
            relationData.junctionSourceColumn = junction.junctionSourceColumn;
            relationData.junctionTargetColumn = junction.junctionTargetColumn;
          }
        }
        let relationId: number | string;
        if (rel.id) {
          if (!this.isSqlRecordUnchanged(existingRel, relationData)) {
            await queryRunner('enfyra_relation')
              .where({ id: rel.id, sourceTableId: id })
              .update(relationData);
          }
          relationId = rel.id;
        } else {
          relationId = await this.insertAndGetId(
            queryRunner,
            'enfyra_relation',
            relationData,
          );
        }
        if (!skipUnchangedPolicy || (!rel.id && Array.isArray((rel as any).fieldPermissions) && (rel as any).fieldPermissions.length > 0)) {
          await this.writeNestedFieldPermissions(
            queryRunner,
            {
              permissions: (rel as any).fieldPermissions,
              subjectFk: 'relationId',
              subjectFkValue: relationId,
            },
            resolveAllowedUsersJunction,
          );
        }

        if (!rel.id && rel.inversePropertyName) {
          if (rel.mappedBy) {
            throw new ValidationException(
              `Relation '${rel.propertyName}' cannot have both 'mappedBy' and 'inversePropertyName'`,
              { relationName: rel.propertyName },
            );
          }
          const existingOnTarget = await queryRunner('enfyra_relation')
            .where({
              sourceTableId: targetTableId,
              propertyName: rel.inversePropertyName,
            })
            .first();
          if (existingOnTarget) {
            throw new ValidationException(
              `Cannot create inverse '${rel.inversePropertyName}' on '${targetTablesMap.get(relationTargetTableMapKey(targetTableId))}': property name already exists`,
              {
                relationName: rel.inversePropertyName,
                targetTable: targetTablesMap.get(
                  relationTargetTableMapKey(targetTableId),
                ),
              },
            );
          }
          const existingInverse = await queryRunner('enfyra_relation')
            .where({ mappedById: relationId })
            .first();
          if (existingInverse) {
            throw new ValidationException(
              `Relation '${rel.propertyName}' already has an inverse '${existingInverse.propertyName}'`,
              { relationName: rel.propertyName },
            );
          }
          let inverseType = rel.type;
          if (rel.type === 'many-to-one') inverseType = 'one-to-many';
          else if (rel.type === 'one-to-many') inverseType = 'many-to-one';
          const inverseData: any = {
            propertyName: rel.inversePropertyName,
            type: inverseType,
            sourceTableId: targetTableId,
            targetTableId: id,
            mappedById: relationId,
            isNullable: rel.isNullable ?? true,
            isSystem: rel.isSystem || false,
            isUpdatable: rel.isUpdatable ?? true,
            isPublished: rel.isPublished ?? true,
            onDelete: resolveSqlRelationOnDelete(rel),
          };
          if (rel.type === 'many-to-many') {
            const owningRel = await queryRunner('enfyra_relation')
              .where({ id: relationId })
              .first();
            if (owningRel?.junctionTableName) {
              inverseData.junctionTableName = owningRel.junctionTableName;
              inverseData.junctionSourceColumn = owningRel.junctionTargetColumn;
              inverseData.junctionTargetColumn = owningRel.junctionSourceColumn;
            }
          }
          await queryRunner('enfyra_relation').insert(inverseData);
          const targetName = targetTablesMap.get(
            relationTargetTableMapKey(targetTableId),
          );
          if (targetName) affectedTableNames.add(targetName);
          this.logger.log(
            `Auto-created inverse relation '${rel.inversePropertyName}' on '${targetName}'`,
          );
        }
      }
    }
  }

  private async insertAndGetId(
    queryRunner: any,
    tableName: string,
    data: any,
  ): Promise<number | string> {
    const dbType = DatabaseConfigService.getInstanceDbType();
    if (dbType === 'postgres') {
      const [result] = await queryRunner(tableName)
        .insert(data)
        .returning('id');
      return result.id;
    }
    const [insertedId] = await queryRunner(tableName).insert(data);
    return insertedId;
  }

  private async getInverseRelationFkColumnNames(
    queryRunner: any,
    tableId: string | number,
    relations: any[],
  ): Promise<Set<string>> {
    const existingRelations = await queryRunner('enfyra_relation')
      .where({ sourceTableId: tableId })
      .select('id', 'propertyName', 'foreignKeyColumn', 'mappedById');
    const existingById = new Map(
      existingRelations.map((rel: any) => [String(rel.id), rel]),
    );
    const columns = new Set<string>();
    for (const rel of relations || []) {
      const existingRel: any = rel.id ? existingById.get(String(rel.id)) : null;
      const isInverse = Boolean(
        rel.mappedBy || rel.mappedById || existingRel?.mappedById,
      );
      if (!isInverse) continue;
      if (rel.foreignKeyColumn) columns.add(rel.foreignKeyColumn);
      if (rel.propertyName) {
        columns.add(getForeignKeyColumnName(rel.propertyName));
      }
      if (existingRel?.foreignKeyColumn) {
        columns.add(existingRel.foreignKeyColumn);
      }
      if (existingRel?.propertyName) {
        columns.add(getForeignKeyColumnName(existingRel.propertyName));
      }
    }
    return columns;
  }

  private async writeNestedRules(
    queryRunner: any,
    opts: {
      rules: any[] | undefined;
      fkField: 'columnId' | 'relationId';
      fkValue: number | string;
    },
  ): Promise<void> {
    if (!Array.isArray(opts.rules)) return;
    const existing = await queryRunner('enfyra_column_rule')
      .where({ [opts.fkField]: opts.fkValue })
      .select('id');
    const deletedIds = getDeletedIds(existing, opts.rules);
    if (deletedIds.length > 0) {
      await queryRunner('enfyra_column_rule')
        .whereIn('id', deletedIds)
        .delete();
    }
    for (const rule of opts.rules) {
      const ruleData: any = {
        ruleType: rule.ruleType,
        value: rule.value != null ? JSON.stringify(rule.value) : null,
        message: rule.message ?? null,
        description: rule.description ?? null,
        isEnabled: rule.isEnabled !== false,
        [opts.fkField]: opts.fkValue,
      };
      if (rule.id) {
        await queryRunner('enfyra_column_rule')
          .where({ id: rule.id })
          .update(ruleData);
      } else {
        await queryRunner('enfyra_column_rule').insert(ruleData);
      }
    }
  }

  private isSqlRecordUnchanged(
    existing: Record<string, any> | null | undefined,
    nextData: Record<string, any>,
  ): boolean {
    if (!existing || typeof existing !== 'object') return false;
    const keys = Object.keys(nextData);
    if (!keys.some((key) => key !== 'id' && existing[key] !== undefined)) {
      return false;
    }
    return keys.every((key) => {
      const expected = nextData[key];
      const current = existing[key];
      if (expected === undefined) return current === null || current === undefined;
      if (typeof expected === 'boolean' && typeof current === 'number') {
        return expected === (current === 1);
      }
      if (
        (key === 'tableId' || key === 'sourceTableId' || key === 'targetTableId' || key === 'mappedById') &&
        current != null &&
        expected != null
      ) {
        return String(current) === String(expected);
      }
      return current === expected;
    });
  }

  private async writeNestedFieldPermissions(
    queryRunner: any,
    opts: {
      permissions: any[] | undefined;
      subjectFk: 'columnId' | 'relationId';
      subjectFkValue: number | string;
    },
    resolveJunction?: () => Promise<any | null>,
  ): Promise<void> {
    if (!Array.isArray(opts.permissions)) return;
    const allowedUsersJunction = resolveJunction
      ? await resolveJunction()
      : await this.getFieldPermissionAllowedUsersJunction(queryRunner);
    const existing = await queryRunner('enfyra_field_permission')
      .where({ [opts.subjectFk]: opts.subjectFkValue })
      .select('id');
    const deletedIds = getDeletedIds(existing, opts.permissions);
    if (deletedIds.length > 0) {
      if (allowedUsersJunction) {
        const junctionRows = await queryRunner(
          allowedUsersJunction.junctionTableName,
        )
          .whereIn(allowedUsersJunction.junctionSourceColumn, deletedIds)
          .select('*');
        if (Array.isArray(junctionRows) && junctionRows.length > 0) {
          await queryRunner(allowedUsersJunction.junctionTableName)
            .whereIn(allowedUsersJunction.junctionSourceColumn, deletedIds)
            .delete();
        }
      }
      await queryRunner('enfyra_field_permission')
        .whereIn('id', deletedIds)
        .delete();
    }
    for (const perm of opts.permissions) {
      const roleId =
        perm.role && typeof perm.role === 'object'
          ? (perm.role.id ?? perm.role._id)
          : perm.role;
      const permData: any = {
        action: perm.action,
        effect: perm.effect ?? 'allow',
        condition:
          perm.condition != null ? JSON.stringify(perm.condition) : null,
        isEnabled: perm.isEnabled !== false,
        description: perm.description ?? null,
        roleId: roleId ?? null,
        columnId: opts.subjectFk === 'columnId' ? opts.subjectFkValue : null,
        relationId:
          opts.subjectFk === 'relationId' ? opts.subjectFkValue : null,
      };
      let permId: number | string;
      if (perm.id) {
        await queryRunner('enfyra_field_permission')
          .where({ id: perm.id })
          .update(permData);
        permId = perm.id;
      } else {
        permId = await this.insertAndGetId(
          queryRunner,
          'enfyra_field_permission',
          permData,
        );
      }
      if (Array.isArray(perm.allowedUsers)) {
        await this.syncAllowedUsers(
          queryRunner,
          permId,
          perm.allowedUsers,
          allowedUsersJunction,
        );
      }
    }
  }

  private async getFieldPermissionAllowedUsersJunction(
    queryRunner: any,
  ): Promise<any | null> {
    const physical = getSqlJunctionPhysicalNames({
      sourceTable: 'enfyra_field_permission',
      propertyName: 'allowedUsers',
      targetTable: 'enfyra_user',
    });
    const legacy = {
      junctionTableName: 'enfyra_field_permission_allowedUsers_enfyra_user',
      junctionSourceColumn: 'enfyra_field_permissionId',
      junctionTargetColumn: 'enfyra_userId',
    };
    if (!queryRunner.schema?.hasTable) return physical;
    if (await queryRunner.schema.hasTable(physical.junctionTableName))
      return physical;
    if (await queryRunner.schema.hasTable(legacy.junctionTableName))
      return legacy;
    return null;
  }

  private async syncAllowedUsers(
    queryRunner: any,
    permId: number | string,
    users: any[],
    junction: any | null,
  ): Promise<void> {
    if (!junction) {
      if (users.length > 0) {
        throw new Error(
          'Field permission allowedUsers junction table is missing',
        );
      }
      return;
    }
    const userIds = users
      .map((u: any) => (typeof u === 'object' ? (u.id ?? u._id) : u))
      .filter((v: any) => v != null);
    await queryRunner(junction.junctionTableName)
      .where({ [junction.junctionSourceColumn]: permId })
      .delete();
    if (userIds.length > 0) {
      await queryRunner(junction.junctionTableName).insert(
        userIds.map((uid: any) => ({
          [junction.junctionSourceColumn]: permId,
          [junction.junctionTargetColumn]: uid,
        })),
      );
    }
  }
}
