import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import {
  CustomException,
  DatabaseException,
  ResourceNotFoundException,
  ValidationException,
} from '../../../domain/exceptions';
import { isPolicyDeny, isPolicyPreview } from '../../../domain/policy';
import { DatabaseConfigService } from '../../../shared/services';
import { TDynamicContext } from '../../../shared/types';
import { logMemory } from '../../../shared/utils/memory-log.util';
import { TCreateTableBody } from '../types/table-handler.types';
import { validateUniquePropertyNames } from '../utils/duplicate-field-check';
import { getDeletedIds } from '../utils/get-deleted-ids';
import {
  getRelationMappedByProperty,
  hasExplicitlyClearedInversePropertyName,
} from '../utils/relation-target-id.util';
import { getSqlJunctionPhysicalNames } from '../utils/sql-junction-naming.util';
import { getRemovedMongoStoredFields } from '../../../engines/mongo/utils/mongo-physical-schema-contract';
import { normalizeTableConstraints } from '../utils/table-constraints.util';
import { assertNoNewRedundantIndexes } from '../utils/schema-index-validation.util';
import { MongoTableHandlerService } from './mongo-table-handler-base.service';
import {
  ensureMongoSingleRecord,
  syncMongoGqlDefinition,
} from './table-post-migration.service';
import { renameMongoAutoTableRoute } from './table-route-artifacts.service';

export class MongoTableUpdateService extends MongoTableHandlerService {
  private extractPrecompiledMongoPlan(context?: TDynamicContext):
    | {
        upDiff: any;
        downDiff: any;
      }
    | undefined {
    const contract = (context as any)?.$schemaContract?.contract;
    if (!contract?.phases) return undefined;
    for (const phase of contract.phases) {
      for (const node of phase.nodes) {
        const plan = node.command?.physicalPlan;
        if (plan && plan.backend === 'mongodb' && plan.upDiff !== undefined) {
          return { upDiff: plan.upDiff, downDiff: plan.downDiff };
        }
      }
    }
    return undefined;
  }

  private isMongoRecordUnchanged(
    existing: Record<string, any> | null | undefined,
    nextData: Record<string, any>,
  ): boolean {
    if (!existing || typeof existing !== 'object') return false;
    const keys = Object.keys(nextData);
    if (!keys.some((key) => key !== '_id' && existing[key] !== undefined)) {
      return false;
    }
    return keys.every((key) => {
      const expected = nextData[key];
      const current = existing[key];
      if (
        key === 'table' ||
        key === 'sourceTable' ||
        key === 'targetTable' ||
        key === 'mappedBy'
      ) {
        return String(current ?? '') === String(expected ?? '');
      }
      if (expected === undefined) {
        return current === undefined || current === null;
      }
      if (
        typeof expected === 'object' ||
        typeof current === 'object'
      ) {
        return (
          JSON.stringify(current ?? null) === JSON.stringify(expected ?? null)
        );
      }
      return current === expected;
    });
  }

  async updateTable(
    id: any,
    body: TCreateTableBody,
    context?: TDynamicContext,
  ) {
    this.tableValidationService.validateColumns(body.columns, 'mongodb');
    const affectedTableNames = new Set<string>();
    const tag = `[mongo:updateTable:${id}]`;
    const stepLog = (msg: string) => this.logger.log(`${tag} ${msg}`);
    const t0 = Date.now();
    let t = Date.now();
    const lap = () => {
      const e = Date.now() - t;
      t = Date.now();
      return e;
    };
    stepLog(`STEP 0 acquiring schema lock`);
    logMemory(this.logger, 'mongo updateTable start', { tableId: id });
    const out = await this.runWithSchemaLock(
      `mongo:update:${id}`,
      async () => {
        this.assertNotAborted();
        stepLog(`STEP 1 lock acquired (+${Date.now() - t0}ms)`);
        logMemory(this.logger, 'mongo updateTable lock acquired', {
          tableId: id,
          waitMs: Date.now() - t0,
        });
        t = Date.now();
        if (body.name && /[A-Z]/.test(body.name)) {
          throw new ValidationException('Table name must be lowercase.', {
            tableName: body.name,
          });
        }
        if (body.name && !/^[a-z0-9_]+$/.test(body.name)) {
          throw new ValidationException('Table name must be snake_case.', {
            tableName: body.name,
          });
        }
        const bodyRelations = body.relations ?? [];
        this.tableValidationService.validateRelations(bodyRelations);
        stepLog(`STEP 2 validated name+relations (+${lap()}ms)`);
        try {
          const queryId = typeof id === 'string' ? new ObjectId(id) : id;
          const exists = await this.queryBuilderService.findOne({
            table: 'enfyra_table',
            where: { _id: queryId },
          });
          stepLog(`STEP 3 fetched enfyra_table (+${lap()}ms)`);
          if (!exists) {
            throw new ResourceNotFoundException('enfyra_table', String(id));
          }
          const tableRenamed = !!body.name && body.name !== exists.name;
          if (tableRenamed) {
            const incomingRelations = await this.mongoService
              .getDb()
              .collection('enfyra_relation')
              .find({
                targetTable: queryId,
                sourceTable: { $ne: queryId },
              })
              .project({ sourceTable: 1 })
              .toArray();
            const incomingSourceIds = [
              ...new Set(
                incomingRelations
                  .map((rel: any) => rel.sourceTable)
                  .filter((sourceId: any) => sourceId != null)
                  .map((sourceId: any) => String(sourceId)),
              ),
            ];
            if (incomingSourceIds.length > 0) {
              const incomingSourceTables = await this.mongoService
                .getDb()
                .collection('enfyra_table')
                .find({
                  _id: {
                    $in: incomingSourceIds.map(
                      (sourceId) => new ObjectId(sourceId),
                    ),
                  },
                })
                .project({ name: 1 })
                .toArray();
              for (const table of incomingSourceTables) {
                if (table?.name) affectedTableNames.add(table.name);
              }
            }
          }
          validateUniquePropertyNames(body.columns || [], body.relations || []);
          stepLog(`STEP 4 validators done (+${lap()}ms)`);
          const oldMetadata = this.runtimeRegistryService.lookupTableByName(
            exists.name,
          );
          stepLog(`STEP 5 loaded oldMetadata (+${lap()}ms)`);
          let preloadedRelations: any[] | null = null;
          if (body.relations) {
            const { data: existingRelations } =
              await this.queryBuilderService.find({
                table: 'enfyra_relation',
                where: {
                  sourceTable: queryId,
                },
              });
            preloadedRelations = existingRelations;
            for (const rel of body.relations) {
              const relId = rel._id || rel.id;
              const existingRel = relId
                ? existingRelations.find(
                    (r: any) => String(r._id) === String(relId),
                  )
                : null;
              if (existingRel && existingRel.type !== rel.type) {
                throw new ValidationException(
                  `Cannot change relation type from '${existingRel.type}' to '${rel.type}' for property '${rel.propertyName}'. Please delete the old relation and create a new one.`,
                  { relationName: rel.propertyName },
                );
              }

              let targetTableObjectId;
              const targetTableIdFromObj =
                typeof rel.targetTable === 'object'
                  ? rel.targetTable._id || rel.targetTable.id
                  : null;
              if (targetTableIdFromObj) {
                try {
                  targetTableObjectId =
                    typeof targetTableIdFromObj === 'string'
                      ? new ObjectId(targetTableIdFromObj)
                      : targetTableIdFromObj;
                } catch {
                  throw new ValidationException(
                    `Target table not found for relation ${rel.propertyName}`,
                    { relationName: rel.propertyName },
                  );
                }
                const targetExists = await this.queryBuilderService.findOne({
                  table: 'enfyra_table',
                  where: { _id: targetTableObjectId },
                });
                if (!targetExists) {
                  throw new ValidationException(
                    `Target table not found for relation ${rel.propertyName}`,
                    { relationName: rel.propertyName },
                  );
                }
              } else if (typeof rel.targetTable === 'string') {
                let targetTableRecord = /^[0-9a-fA-F]{24}$/.test(rel.targetTable)
                  ? await this.queryBuilderService.findOne({
                      table: 'enfyra_table',
                      where: { _id: new ObjectId(rel.targetTable) },
                    })
                  : null;
                if (!targetTableRecord) {
                  targetTableRecord =
                    await this.queryBuilderService.findOne({
                      table: 'enfyra_table',
                      where: { name: rel.targetTable },
                    });
                }
                if (!targetTableRecord) {
                  throw new ValidationException(
                    `Target table not found for relation ${rel.propertyName}`,
                    { relationName: rel.propertyName },
                  );
                }
                targetTableObjectId =
                  typeof targetTableRecord._id === 'string'
                    ? new ObjectId(targetTableRecord._id)
                    : targetTableRecord._id;
              }

              const mappedByProperty = getRelationMappedByProperty(rel);
              if (mappedByProperty && targetTableObjectId) {
                const { data: owningRels } =
                  await this.queryBuilderService.find({
                    table: 'enfyra_relation',
                    where: {
                      sourceTable: targetTableObjectId,
                      propertyName: mappedByProperty,
                    },
                  });
                if (owningRels.length === 0) {
                  throw new ValidationException(
                    `mappedBy relation '${mappedByProperty}' not found for relation ${rel.propertyName}`,
                    {
                      relationName: rel.propertyName,
                      mappedBy: mappedByProperty,
                    },
                  );
                }
              }
            }
          }
          assertNoNewRedundantIndexes({ ...oldMetadata, ...body }, oldMetadata);
          const allowedConstraintFields = this.getAllowedConstraintFields(body);
          const requestedUniques =
            body.uniques ?? exists.uniques ?? oldMetadata?.uniques;
          const constraints = normalizeTableConstraints({
            uniques: requestedUniques,
            indexes: body.indexes,
            columns: body.columns || [],
            renames: this.getConstraintFieldRenames(oldMetadata, body),
            ...(allowedConstraintFields == null
              ? {}
              : { allowedFields: allowedConstraintFields }),
          });
          const bodyUniques = constraints.uniques;
          const bodyIndexes =
            body.indexes === undefined ? undefined : constraints.indexes;

          let schemaDecision: any = null;
          if (oldMetadata) {
            const afterMetadata = {
              name: body.name ?? exists.name,
              columns: body.columns ?? oldMetadata?.columns ?? [],
              relations: body.relations ?? oldMetadata?.relations ?? [],
              uniques: bodyUniques ?? exists.uniques ?? oldMetadata?.uniques,
              indexes: bodyIndexes ?? exists.indexes ?? oldMetadata?.indexes,
            };
            schemaDecision = await this.policyService.checkSchemaMigration({
              operation: 'update',
              tableName: exists.name,
              data: body,
              currentUser: context?.$user,
              beforeMetadata: oldMetadata,
              afterMetadata,
              requestContext: context,
            });
            if (isPolicyPreview(schemaDecision)) {
              return { _preview: true, ...schemaDecision.details };
            }
            if (isPolicyDeny(schemaDecision)) {
              throw new ValidationException(
                schemaDecision.message,
                schemaDecision.details,
              );
            }
            stepLog(`STEP 6 policy checked (+${lap()}ms)`);
          }
          stepLog(`STEP 6b capturing raw metadata snapshot...`);
          const rawSnapshot =
            await this.mongoMetadataSnapshotService.captureRawMetadataSnapshot(
              queryId,
            );
          stepLog(`STEP 6b snapshot captured (+${lap()}ms)`);
          const skipUnchangedPolicyMetadata =
            (context as any)?.$schemaContract?.contract?.context?.diff
              ?.policyMetadataChanged === false;
          const updateData: any = {};
          if ('name' in body && body.name !== exists.name)
            updateData.name = body.name;
          if ('alias' in body && body.alias !== exists.alias)
            updateData.alias = body.alias;
          if ('description' in body && body.description !== exists.description)
            updateData.description = body.description;
          if (
            'uniques' in body ||
            (body.columns || []).some(
              (column: any) => column.isUnique !== undefined,
            )
          ) {
            if (
              JSON.stringify(exists.uniques ?? []) !==
              JSON.stringify(bodyUniques ?? [])
            ) {
              updateData.uniques = bodyUniques;
            }
          }
          if (
            'indexes' in body &&
            JSON.stringify(exists.indexes ?? []) !==
              JSON.stringify(bodyIndexes ?? [])
          ) {
            updateData.indexes = bodyIndexes;
          }
          if (
            'isSingleRecord' in body &&
            body.isSingleRecord !== exists.isSingleRecord
          )
            updateData.isSingleRecord = body.isSingleRecord;
          if (
            'validateBody' in body &&
            body.validateBody !== exists.validateBody
          )
            updateData.validateBody = body.validateBody;
          if (Object.keys(updateData).length > 0) {
            this.assertNotAborted();
            await this.queryBuilderService.update(
              'enfyra_table',
              id,
              updateData,
            );
          }
          await renameMongoAutoTableRoute({
            mongoService: this.mongoService,
            tableId: queryId,
            oldTableName: exists.name,
            newTableName: body.name,
          });
          if (tableRenamed) {
            this.assertNotAborted();
            await this.mongoService
              .getDb()
              .collection('enfyra_relation')
              .updateMany(
                { sourceTable: queryId },
                { $set: { sourceTableName: body.name, updatedAt: new Date() } },
              );
            await this.mongoService
              .getDb()
              .collection('enfyra_relation')
              .updateMany(
                { targetTable: queryId },
                { $set: { targetTableName: body.name, updatedAt: new Date() } },
              );
          }
          stepLog(`STEP 7 updated enfyra_table row (+${lap()}ms)`);
          const renamedColumns: Array<{ oldName: string; newName: string }> =
            [];
          if (body.columns) {
            const { data: existingColumns } =
              await this.queryBuilderService.find({
                table: 'enfyra_column',
                where: {
                  table: queryId,
                },
              });
            const deletedColumnIds = getDeletedIds(
              existingColumns,
              body.columns,
            );
            for (const colId of deletedColumnIds) {
              this.assertNotAborted();
              const colObjectId =
                typeof colId === 'string' ? new ObjectId(colId) : colId;
              await this.mongoService
                .getDb()
                .collection('enfyra_column_rule')
                .deleteMany({ column: colObjectId });
              await this.mongoService
                .getDb()
                .collection('enfyra_field_permission')
                .deleteMany({ column: colObjectId });
              await this.queryBuilderService.delete('enfyra_column', colId);
            }
            for (const col of body.columns) {
              this.assertNotAborted();
              if (col._id || col.id) {
                const colId = col._id || col.id;
                const existingCol = existingColumns.find(
                  (c: any) => c._id?.toString() === colId.toString(),
                );
                if (existingCol && existingCol.name !== col.name) {
                  renamedColumns.push({
                    oldName: existingCol.name,
                    newName: col.name,
                  });
                }
              }
            }
            const columnIds = [];
            for (const col of body.columns) {
              this.assertNotAborted();
              const columnData = {
                name: col.name,
                type: col.type,
                isPrimary: col.isPrimary || false,
                isGenerated: col.isGenerated || false,
                isNullable: col.isNullable ?? true,
                isSystem: col.isSystem || false,
                isUpdatable: col.isUpdatable ?? true,
                isPublished: col.isPublished ?? true,
                ...(col._id || col.id
                  ? {}
                  : { isEncrypted: col.isEncrypted ?? false }),
                // `false`, `0`, and `''` are valid declared defaults, so this
                // must test for absence rather than truthiness.
                defaultValue: col.defaultValue ?? null,
                options: col.options || null,
                description: col.description,
                placeholder: col.placeholder,
                metadata: col.metadata ?? null,
                table: queryId,
              };
              let colObjectId;
              if (col._id || col.id) {
                const colId = col._id || col.id;
                const existingCol = existingColumns.find(
                  (c: any) => String(c._id ?? c.id) === String(colId),
                );
                if (!this.isMongoRecordUnchanged(existingCol, columnData)) {
                  await this.queryBuilderService.update(
                    'enfyra_column',
                    colId,
                    columnData,
                  );
                }
                colObjectId =
                  typeof colId === 'string' ? new ObjectId(colId) : colId;
              } else {
                const inserted = await this.queryBuilderService.insert(
                  'enfyra_column',
                  columnData,
                );
                colObjectId =
                  typeof inserted._id === 'string'
                    ? new ObjectId(inserted._id)
                    : inserted._id;
              }
              columnIds.push(colObjectId);
              if (
                !skipUnchangedPolicyMetadata ||
                (!(col._id || col.id) &&
                  Array.isArray((col as any).rules) &&
                  (col as any).rules.length > 0)
              ) {
                await this.writeNestedRulesMongo({
                  rules: (col as any).rules,
                  subjectFk: 'column',
                  subjectFkValue: colObjectId,
                });
              }
              if (
                !skipUnchangedPolicyMetadata ||
                (!(col._id || col.id) &&
                  Array.isArray((col as any).fieldPermissions) &&
                  (col as any).fieldPermissions.length > 0)
              ) {
                await this.writeNestedFieldPermissionsMongo({
                  permissions: (col as any).fieldPermissions,
                  subjectFk: 'column',
                  subjectFkValue: colObjectId,
                });
              }
            }
          }
          stepLog(
            `STEP 8 processed ${body.columns?.length ?? 0} column(s) (+${lap()}ms)`,
          );
          if (body.relations) {
            const existingRelations =
              preloadedRelations ??
              (
                await this.queryBuilderService.find({
                  table: 'enfyra_relation',
                  where: {
                    sourceTable: queryId,
                  },
                })
              ).data;
            const deletedRelationIds = getDeletedIds(
              existingRelations,
              body.relations,
            );
            for (const relId of deletedRelationIds) {
              this.assertNotAborted();
              const relObjectId =
                typeof relId === 'string' ? new ObjectId(relId) : relId;
              await this.mongoService
                .getDb()
                .collection('enfyra_field_permission')
                .deleteMany({ relation: relObjectId });
              const deletedRelation = existingRelations.find(
                (r: any) => r._id?.toString() === relId.toString(),
              );
              if (deletedRelation) {
                const { data: inverseRels } =
                  await this.queryBuilderService.find({
                    table: 'enfyra_relation',
                    where: { mappedBy: deletedRelation._id },
                  });
                for (const inv of inverseRels) {
                  this.assertNotAborted();
                  if (inv.sourceTableName) {
                    affectedTableNames.add(inv.sourceTableName);
                  } else if (inv.sourceTable) {
                    const invTable = await this.queryBuilderService.findOne({
                      table: 'enfyra_table',
                      where: { _id: inv.sourceTable },
                    });
                    if (invTable?.name) affectedTableNames.add(invTable.name);
                  }
                  await this.mongoService
                    .getDb()
                    .collection('enfyra_field_permission')
                    .deleteMany({ relation: inv._id });
                  await this.queryBuilderService.delete(
                    'enfyra_relation',
                    inv._id,
                  );
                }
              }
              await this.queryBuilderService.delete('enfyra_relation', relId);
            }
            const detachedInverseOwnerIds = body.relations
              .filter(
                (relation: any) =>
                  (relation._id || relation.id) &&
                  !getRelationMappedByProperty(relation) &&
                  !relation.mappedById &&
                  !relation.mappedByRelationId &&
                  hasExplicitlyClearedInversePropertyName(relation),
              )
              .map((relation: any) => relation._id || relation.id);
            for (const ownerId of detachedInverseOwnerIds) {
              this.assertNotAborted();
              const mappedBy =
                typeof ownerId === 'string' ? new ObjectId(ownerId) : ownerId;
              const { data: detachedInverses } =
                await this.queryBuilderService.find({
                  table: 'enfyra_relation',
                  where: { mappedBy },
                });
              for (const inverse of detachedInverses) {
                this.assertNotAborted();
                if (inverse.sourceTableName) {
                  affectedTableNames.add(inverse.sourceTableName);
                } else if (inverse.sourceTable) {
                  const invTable = await this.queryBuilderService.findOne({
                    table: 'enfyra_table',
                    where: { _id: inverse.sourceTable },
                  });
                  if (invTable?.name) affectedTableNames.add(invTable.name);
                }
                await this.mongoService
                  .getDb()
                  .collection('enfyra_field_permission')
                  .deleteMany({ relation: inverse._id });
                await this.queryBuilderService.delete(
                  'enfyra_relation',
                  inverse._id,
                );
              }
            }
            const relationIds = [];
            for (const rel of body.relations) {
              this.assertNotAborted();
              const relId = rel._id || rel.id;
              const existingRel = relId
                ? existingRelations.find(
                    (r: any) => String(r._id) === String(relId),
                  )
                : null;
              if (existingRel && existingRel.type !== rel.type) {
                throw new ValidationException(
                  `Cannot change relation type from '${existingRel.type}' to '${rel.type}' for property '${rel.propertyName}'. Please delete the old relation and create a new one.`,
                  { relationName: rel.propertyName },
                );
              }
              let targetTableObjectId;
              const targetTableIdFromObj =
                typeof rel.targetTable === 'object'
                  ? rel.targetTable._id || rel.targetTable.id
                  : null;
              let resolvedTargetTableName: string | undefined;
              if (targetTableIdFromObj) {
                targetTableObjectId =
                  typeof targetTableIdFromObj === 'string'
                    ? new ObjectId(targetTableIdFromObj)
                    : targetTableIdFromObj;
              } else if (typeof rel.targetTable === 'string') {
                let targetTableRecord = /^[0-9a-fA-F]{24}$/.test(rel.targetTable)
                  ? await this.queryBuilderService.findOne({
                      table: 'enfyra_table',
                      where: { _id: new ObjectId(rel.targetTable) },
                    })
                  : null;
                if (!targetTableRecord) {
                  targetTableRecord =
                    await this.queryBuilderService.findOne({
                      table: 'enfyra_table',
                      where: { name: rel.targetTable },
                    });
                }
                if (targetTableRecord) {
                  targetTableObjectId =
                    typeof targetTableRecord._id === 'string'
                      ? new ObjectId(targetTableRecord._id)
                      : targetTableRecord._id;
                  resolvedTargetTableName = targetTableRecord.name;
                }
              }
              if (!targetTableObjectId) {
                throw new ValidationException(
                  `Target table not found for relation ${rel.propertyName}`,
                  { relationName: rel.propertyName },
                );
              }
              if (typeof rel.targetTable === 'string' && !resolvedTargetTableName) {
                resolvedTargetTableName = rel.targetTable;
              } else if (!resolvedTargetTableName) {
                resolvedTargetTableName = rel.targetTable?.name;
                if (!resolvedTargetTableName) {
                  const targetRec = await this.queryBuilderService.findOne({
                    table: 'enfyra_table',
                    where: { _id: targetTableObjectId },
                  });
                  resolvedTargetTableName = targetRec?.name;
                }
              }
              if (resolvedTargetTableName) {
                affectedTableNames.add(resolvedTargetTableName);
              }
              let updateResolvedMappedBy = existingRel?.mappedBy || null;
              const mappedByProperty = getRelationMappedByProperty(rel);
              if (mappedByProperty) {
                const { data: owningRels } =
                  await this.queryBuilderService.find({
                    table: 'enfyra_relation',
                    where: {
                      sourceTable: targetTableObjectId,
                      propertyName: mappedByProperty,
                    },
                  });
                if (owningRels.length > 0)
                  updateResolvedMappedBy = owningRels[0]._id;
              }
              const relationData: any = {
                propertyName: rel.propertyName,
                type: rel.type,
                sourceTable: queryId,
                targetTable: targetTableObjectId,
                targetTableName: resolvedTargetTableName || exists.name,
                sourceTableName: exists.name,
                mappedBy: updateResolvedMappedBy,
                isNullable: rel.isNullable ?? true,
                isSystem: rel.isSystem || false,
                isUpdatable: rel.isUpdatable ?? true,
                isPublished: rel.isPublished ?? true,
                onDelete: rel.onDelete || 'SET NULL',
                description: rel.description,
              };
              const ownsMongoReference =
                (rel.type === 'many-to-one' || rel.type === 'one-to-one') &&
                !updateResolvedMappedBy;
              if (ownsMongoReference) {
                relationData.foreignKeyColumn =
                  existingRel?.foreignKeyColumn ||
                  rel.foreignKeyColumn ||
                  rel.propertyName;
              } else if (
                updateResolvedMappedBy &&
                rel.type !== 'many-to-many'
              ) {
                const owningRel = await this.queryBuilderService.findOne({
                  table: 'enfyra_relation',
                  where: { _id: updateResolvedMappedBy },
                });
                relationData.foreignKeyColumn =
                  owningRel?.foreignKeyColumn ||
                  owningRel?.propertyName ||
                  null;
              } else {
                relationData.foreignKeyColumn = null;
              }
              const targetRelName = resolvedTargetTableName;
              if (rel.type === 'many-to-many' && targetRelName) {
                if (updateResolvedMappedBy) {
                  const owningRel = await this.queryBuilderService.findOne({
                    table: 'enfyra_relation',
                    where: { _id: updateResolvedMappedBy },
                  });
                  if (owningRel?.junctionTableName) {
                    relationData.junctionTableName =
                      owningRel.junctionTableName;
                    relationData.junctionSourceColumn =
                      owningRel.junctionTargetColumn;
                    relationData.junctionTargetColumn =
                      owningRel.junctionSourceColumn;
                  }
                } else if (existingRel?.junctionTableName) {
                  relationData.junctionTableName =
                    existingRel.junctionTableName;
                  relationData.junctionSourceColumn =
                    existingRel.junctionSourceColumn;
                  relationData.junctionTargetColumn =
                    existingRel.junctionTargetColumn;
                } else {
                  const junction = getSqlJunctionPhysicalNames({
                    sourceTable: exists.name,
                    propertyName: rel.propertyName,
                    targetTable: targetRelName,
                  });
                  relationData.junctionTableName = junction.junctionTableName;
                  relationData.junctionSourceColumn =
                    junction.junctionSourceColumn;
                  relationData.junctionTargetColumn =
                    junction.junctionTargetColumn;
                }
              }
              let relObjectId;
              if (relId) {
                if (!this.isMongoRecordUnchanged(existingRel, relationData)) {
                  await this.queryBuilderService.update(
                    'enfyra_relation',
                    relId,
                    relationData,
                  );
                }
                relObjectId =
                  typeof relId === 'string' ? new ObjectId(relId) : relId;
              } else {
                const inserted = await this.queryBuilderService.insert(
                  'enfyra_relation',
                  relationData,
                );
                relObjectId =
                  typeof inserted._id === 'string'
                    ? new ObjectId(inserted._id)
                    : inserted._id;
              }
              relationIds.push(relObjectId);
              if (
                !skipUnchangedPolicyMetadata ||
                (!relId &&
                  Array.isArray((rel as any).fieldPermissions) &&
                  (rel as any).fieldPermissions.length > 0)
              ) {
                await this.writeNestedFieldPermissionsMongo({
                  permissions: (rel as any).fieldPermissions,
                  subjectFk: 'relation',
                  subjectFkValue: relObjectId,
                });
              }
              if (rel.inversePropertyName && !(rel._id || rel.id)) {
                if (mappedByProperty) {
                  throw new ValidationException(
                    `Relation '${rel.propertyName}' cannot have both 'mappedBy' and 'inversePropertyName'`,
                    { relationName: rel.propertyName },
                  );
                }
                const { data: existingOnTarget } =
                  await this.queryBuilderService.find({
                    table: 'enfyra_relation',
                    where: {
                      sourceTable: targetTableObjectId,
                      propertyName: rel.inversePropertyName,
                    },
                  });
                if (existingOnTarget.length > 0) {
                  throw new ValidationException(
                    `Cannot create inverse '${rel.inversePropertyName}' on target table: property name already exists`,
                    { relationName: rel.inversePropertyName },
                  );
                }
                const { data: existingInverse } =
                  await this.queryBuilderService.find({
                    table: 'enfyra_relation',
                    where: { mappedBy: relObjectId },
                  });
                if (existingInverse.length > 0) {
                  throw new ValidationException(
                    `Relation '${rel.propertyName}' already has an inverse '${existingInverse[0].propertyName}'`,
                    { relationName: rel.propertyName },
                  );
                }
                let inverseType = rel.type;
                if (rel.type === 'many-to-one') inverseType = 'one-to-many';
                else if (rel.type === 'one-to-many')
                  inverseType = 'many-to-one';
                const inverseData: any = {
                  propertyName: rel.inversePropertyName,
                  type: inverseType,
                  sourceTable: targetTableObjectId,
                  targetTable: queryId,
                  sourceTableName: resolvedTargetTableName,
                  targetTableName: exists.name,
                  mappedBy: relObjectId,
                  isNullable: rel.isNullable ?? true,
                  isSystem: false,
                  isUpdatable: rel.isUpdatable ?? true,
                  isPublished: rel.isPublished ?? true,
                  onDelete: rel.onDelete || 'SET NULL',
                };
                if (rel.type === 'many-to-one' || rel.type === 'one-to-one') {
                  inverseData.foreignKeyColumn =
                    relationData.foreignKeyColumn ||
                    rel.foreignKeyColumn ||
                    rel.propertyName;
                }
                if (rel.type === 'many-to-many' && targetRelName) {
                  const junction = getSqlJunctionPhysicalNames({
                    sourceTable: exists.name,
                    propertyName: rel.propertyName,
                    targetTable: targetRelName,
                  });
                  inverseData.junctionTableName = junction.junctionTableName;
                  inverseData.junctionSourceColumn =
                    junction.junctionTargetColumn;
                  inverseData.junctionTargetColumn =
                    junction.junctionSourceColumn;
                }
                await this.queryBuilderService.insert(
                  'enfyra_relation',
                  inverseData,
                );
                const invTargetName =
                  resolvedTargetTableName ||
                  (typeof rel.targetTable === 'string'
                    ? rel.targetTable
                    : rel.targetTable?.name);
                if (invTargetName) affectedTableNames.add(invTargetName);
                this.logger.log(
                  `Auto-created inverse relation '${rel.inversePropertyName}'`,
                );
              }
            }
          }
          stepLog(
            `STEP 9 processed ${body.relations?.length ?? 0} relation(s) (+${lap()}ms)`,
          );
          const finalMetadata =
            await this.mongoMetadataSnapshotService.getFullTableMetadata(id);
          stepLog(`STEP 10 loaded finalMetadata (+${lap()}ms)`);

          if (
            schemaDecision?.details?.schemaChanged === true &&
            oldMetadata &&
            finalMetadata
          ) {
            this.assertNotAborted();
            stepLog(
              `STEP 11 running schemaMigrationService.updateCollection...`,
            );
            try {
              await this.mongoSchemaMigrationService.updateCollection(
                exists.name,
                oldMetadata,
                finalMetadata,
                rawSnapshot,
                this.extractPrecompiledMongoPlan(context),
              );
              stepLog(`STEP 11 updateCollection done (+${lap()}ms)`);
            } catch (ddlError: any) {
              stepLog(
                `STEP 11 updateCollection FAILED, restoring metadata from snapshot...`,
              );
              this.loggingService.error(
                'DDL failed after metadata update, restoring metadata from snapshot',
                {
                  context: 'updateTable',
                  error: ddlError.message,
                  tableName: exists.name,
                },
              );
              await this.mongoMetadataSnapshotService
                .restoreMetadataFromSnapshot(rawSnapshot, queryId)
                .catch((restoreErr) => {
                  this.loggingService.error(
                    'Metadata restore ALSO failed — manual intervention required',
                    {
                      context: 'updateTable',
                      error: restoreErr.message,
                      tableName: exists.name,
                    },
                  );
                });
              throw ddlError;
            }

            const oldM2mJunctions = new Set<string>(
              (oldMetadata.relations || [])
                .filter(
                  (r: any) =>
                    r.type === 'many-to-many' &&
                    !r.mappedBy &&
                    r.junctionTableName,
                )
                .map((r: any) => r.junctionTableName as string),
            );
            const newM2mJunctions = (finalMetadata.relations || []).filter(
              (r: any) =>
                r.type === 'many-to-many' && !r.mappedBy && r.junctionTableName,
            );
            for (const j of newM2mJunctions) {
              this.assertNotAborted();
              if (!oldM2mJunctions.has(j.junctionTableName)) {
                await this.mongoSchemaMigrationService.ensureJunctionCollection(
                  j.junctionTableName,
                  j.junctionSourceColumn,
                  j.junctionTargetColumn,
                );
              }
            }
            for (const oldJunctionName of [...oldM2mJunctions]) {
              this.assertNotAborted();
              if (
                !newM2mJunctions.some(
                  (r: any) => r.junctionTableName === oldJunctionName,
                )
              ) {
                await this.mongoSchemaMigrationService.dropJunctionCollection(
                  oldJunctionName,
                );
              }
            }
            if (body.name && body.name !== exists.name) {
              for (const rel of oldMetadata.relations || []) {
                this.assertNotAborted();
                if (
                  rel.type !== 'many-to-many' ||
                  rel.mappedBy ||
                  !rel.junctionTableName
                )
                  continue;
                if (
                  !newM2mJunctions.some(
                    (r: any) => r.junctionTableName === rel.junctionTableName,
                  )
                )
                  continue;
                const newJunction = getSqlJunctionPhysicalNames({
                  sourceTable: body.name,
                  propertyName: rel.propertyName,
                  targetTable: rel.targetTableName,
                }).junctionTableName;
                if (rel.junctionTableName !== newJunction) {
                  await this.mongoSchemaMigrationService.renameJunctionCollection(
                    rel.junctionTableName,
                    newJunction,
                  );
                }
              }
            }
            stepLog(`STEP 12 junction collections synced (+${lap()}ms)`);
          }

          const runtimeContract = (context as any)?.$schemaContract?.contract;
          const removedFields =
            runtimeContract?.context?.source && runtimeContract?.context?.target
              ? getRemovedMongoStoredFields(
                  runtimeContract.context.source,
                  runtimeContract.context.target,
                )
              : [];
          if (
            runtimeContract &&
            (renamedColumns.length > 0 || removedFields.length > 0)
          ) {
            this.assertNotAborted();
            await this.mongoPhysicalMigrationService.applyRuntimeFieldChanges(
              body.name || exists.name,
              renamedColumns,
              removedFields,
            );
            stepLog(
              `STEP 13 applied runtime physical field changes (+${lap()}ms)`,
            );
          } else if (renamedColumns.length > 0) {
            this.assertNotAborted();
            await this.mongoPhysicalMigrationService.enqueueFieldRenames(
              body.name || exists.name,
              renamedColumns,
            );
            stepLog(`STEP 13 queued physical field rename jobs (+${lap()}ms)`);
          }

          if (body.isSingleRecord === true && !exists.isSingleRecord) {
            this.assertNotAborted();
            await ensureMongoSingleRecord({
              mongoService: this.mongoService,
              tableName: exists.name,
              columns: finalMetadata?.columns || [],
              collapseExtraRows: true,
            });
          }

          if (body.graphqlEnabled !== undefined) {
            this.assertNotAborted();
            const pkField = DatabaseConfigService.getPkField();
            await syncMongoGqlDefinition({
              mongoService: this.mongoService,
              queryBuilderService: this.queryBuilderService,
              tableId: exists[pkField],
              isEnabled: body.graphqlEnabled === true,
              isSystem: exists.isSystem || false,
            });
            stepLog(`STEP 14 enfyra_graphql sync done (+${lap()}ms)`);
          }

          finalMetadata.affectedTables = [...affectedTableNames];
          finalMetadata.tableRenames = tableRenamed
            ? [
                {
                  id: String(queryId),
                  oldName: exists.name,
                  newName: body.name,
                },
              ]
            : undefined;
          stepLog(`STEP 15 isSingleRecord cleanup done (+${lap()}ms)`);
          return finalMetadata;
        } catch (error: any) {
          this.loggingService.error('Collection update failed', {
            context: 'updateTable',
            error: error.message,
            stack: error.stack,
            tableId: id,
            collectionName: body?.name,
          });
          if (error instanceof CustomException) throw error;
          throw new DatabaseException(
            `Failed to update collection: ${error.message}`,
            {
              tableId: id,
              operation: 'update',
            },
          );
        }
      },
      (context as any)?.$onLockAcquired,
    );
    stepLog(`STEP DONE total=${Date.now() - t0}ms`);
    logMemory(this.logger, 'mongo updateTable done', {
      tableId: id,
      durationMs: Date.now() - t0,
    });
    return out;
  }
}
