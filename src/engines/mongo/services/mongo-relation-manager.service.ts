import { Logger } from '../../../shared/logger';
import type { Collection, Document } from 'mongodb';
import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import { RuntimeRegistryService } from '../../cache';
import {
  normalizeRelationOnDelete,
  TRelationOnDeleteAction,
} from '../utils/mongo-relation-on-delete.util';
import { resolveMongoJunctionInfo } from '../utils/mongo-junction.util';
import { getMongoStoredRelationField } from '../utils/mongo-physical-schema-contract';
import { ValidationException } from '../../../domain/exceptions';
import { isMetadataTable } from '../../../shared/utils/cache-events.constants';

const M2M_PENDING = Symbol('mongoService.m2mPending');

export class MongoRelationManagerService {
  private readonly logger = new Logger(MongoRelationManagerService.name);

  private readonly runtimeRegistryService: RuntimeRegistryService;

  constructor(deps: { runtimeRegistryService: RuntimeRegistryService }) {
    this.runtimeRegistryService = deps.runtimeRegistryService;
  }

  async stripInverseRelations(tableName: string, data: any): Promise<any> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata?.relations) {
      return data;
    }

    const result = { ...data };

    for (const relation of metadata.relations) {
      if (relation.type === 'many-to-many') continue;

      const isInverse = relation.type === 'one-to-many' || relation.isInverse;

      if (isInverse && relation.propertyName in result) {
        delete result[relation.propertyName];
      }
    }

    return result;
  }

  async updateInverseRelationsOnUpdate(
    tableName: string,
    recordId: ObjectId,
    oldData: any,
    newData: any,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata || !metadata.relations) {
      return;
    }

    for (const relation of metadata.relations) {
      if (relation.type === 'many-to-many') {
        continue;
      }
      if (!relation.mappedBy) {
        continue;
      }

      const fieldName =
        getMongoStoredRelationField(relation) || relation.propertyName;

      if (!(fieldName in newData)) {
        continue;
      }

      const oldValue = oldData?.[fieldName];
      const newValue = newData?.[fieldName];

      const targetCollection = relation.targetTableName || relation.targetTable;

      if (['many-to-one', 'one-to-one'].includes(relation.type)) {
        const oldId =
          oldValue instanceof ObjectId
            ? oldValue
            : oldValue
              ? typeof oldValue === 'object' && oldValue._id
                ? new ObjectId(oldValue._id)
                : new ObjectId(oldValue)
              : null;
        const newId =
          newValue instanceof ObjectId
            ? newValue
            : newValue
              ? typeof newValue === 'object' && newValue._id
                ? new ObjectId(newValue._id)
                : new ObjectId(newValue)
              : null;

        if (oldId && (!newId || oldId.toString() !== newId.toString())) {
          if (relation.type === 'many-to-one') {
            await getCollection(targetCollection).updateOne({ _id: oldId }, {
              $pull: { [relation.mappedBy]: recordId },
            } as any);
          } else {
            await getCollection(targetCollection).updateOne({ _id: oldId }, {
              $unset: { [relation.mappedBy]: '' },
            } as any);
          }
        }

        if (newId && (!oldId || oldId.toString() !== newId.toString())) {
          if (relation.type === 'many-to-one') {
            await getCollection(targetCollection).updateOne(
              { _id: newId },
              { $addToSet: { [relation.mappedBy]: recordId } },
            );
          } else {
            await getCollection(targetCollection).updateOne(
              { _id: newId },
              { $set: { [relation.mappedBy]: recordId } },
            );
          }
        }
      } else if (['one-to-many', 'many-to-many'].includes(relation.type)) {
        const oldIds = Array.isArray(oldValue)
          ? oldValue.map((v) => {
              if (v instanceof ObjectId) return v;
              if (typeof v === 'object' && v._id) return new ObjectId(v._id);
              return new ObjectId(v);
            })
          : [];
        const newIds = Array.isArray(newValue)
          ? newValue.map((v) => {
              if (v instanceof ObjectId) return v;
              if (typeof v === 'object' && v._id) return new ObjectId(v._id);
              return new ObjectId(v);
            })
          : [];

        const removed = oldIds.filter(
          (oldId) =>
            !newIds.some((newId) => newId.toString() === oldId.toString()),
        );
        const added = newIds.filter(
          (newId) =>
            !oldIds.some((oldId) => oldId.toString() === newId.toString()),
        );

        for (const targetId of removed) {
          if (relation.type === 'one-to-many') {
            await getCollection(targetCollection).updateOne({ _id: targetId }, {
              $unset: { [relation.mappedBy]: '' },
            } as any);
          } else {
            await getCollection(targetCollection).updateOne({ _id: targetId }, {
              $pull: { [relation.mappedBy]: recordId },
            } as any);
          }
        }

        for (const targetId of added) {
          if (relation.type === 'one-to-many') {
            await getCollection(targetCollection).updateOne(
              { _id: targetId },
              { $set: { [relation.mappedBy]: recordId } },
            );
          } else {
            await getCollection(targetCollection).updateOne(
              { _id: targetId },
              { $addToSet: { [relation.mappedBy]: recordId } },
            );
          }
        }
      }
    }
  }

  async processNestedRelations(
    tableName: string,
    data: any,
    getCollection: (name: string) => Collection<Document>,
    checkPolicy: (
      tableName: string,
      operation: 'create' | 'update' | 'delete',
      data: any,
    ) => Promise<void>,
    insertOne: (collectionName: string, data: any) => Promise<any>,
    updateOne: (collectionName: string, id: string, data: any) => Promise<any>,
  ): Promise<any> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata || !metadata.relations) {
      return data;
    }

    const processed = { ...data };
    await this.validateRelationReferences(tableName, processed, getCollection);

    for (const relation of metadata.relations) {
      const inputFieldName = relation.propertyName;
      const storedFieldName =
        getMongoStoredRelationField(relation) || inputFieldName;
      const fieldName =
        inputFieldName in processed ? inputFieldName : storedFieldName;

      if (!(fieldName in processed)) continue;

      const isInverse =
        relation.type === 'one-to-many' ||
        (relation.type === 'one-to-one' &&
          (relation.mappedBy || relation.isInverse));

      if (isInverse) {
        continue;
      }

      const fieldValue = processed[fieldName];
      const targetCollection = relation.targetTableName || relation.targetTable;

      if (fieldValue === null || fieldValue === undefined) {
        if (relation.type === 'many-to-many') {
          this.setM2mPending(processed, fieldName, []);
          delete processed[fieldName];
        } else {
          processed[storedFieldName] = null;
          if (storedFieldName !== fieldName) delete processed[fieldName];
        }
        continue;
      }

      if (['many-to-one', 'one-to-one'].includes(relation.type)) {
        if (
          typeof fieldValue !== 'object' ||
          Array.isArray(fieldValue) ||
          fieldValue instanceof ObjectId ||
          fieldValue instanceof Date
        ) {
          if (typeof fieldValue === 'string' && fieldValue.length === 24) {
            try {
              processed[storedFieldName] = new ObjectId(fieldValue);
            } catch (_) {}
          } else if (storedFieldName !== fieldName) {
            processed[storedFieldName] = fieldValue;
          }
          if (storedFieldName !== fieldName) delete processed[fieldName];
          continue;
        }

        const { _id: nestedId, id, ...nestedData } = fieldValue;
        const hasDataToUpdate = Object.keys(nestedData).length > 0;

        if (!nestedId && !id) {
          if (hasDataToUpdate) {
            await checkPolicy(targetCollection, 'create', nestedData);
            const inserted = await insertOne(targetCollection, nestedData);
            processed[storedFieldName] = new ObjectId(inserted._id);
          } else {
            processed[storedFieldName] = null;
          }
        } else if (hasDataToUpdate) {
          const idToUse = nestedId || id;
          const payloadWithId = { ...nestedData, _id: idToUse };
          await checkPolicy(targetCollection, 'update', payloadWithId);
          await updateOne(targetCollection, idToUse, nestedData);
          processed[storedFieldName] =
            typeof idToUse === 'string' ? new ObjectId(idToUse) : idToUse;
        } else {
          const idToUse = nestedId || id;
          processed[storedFieldName] =
            typeof idToUse === 'string' ? new ObjectId(idToUse) : idToUse;
        }
        if (storedFieldName !== fieldName) delete processed[fieldName];
      } else if (['one-to-many', 'many-to-many'].includes(relation.type)) {
        if (!Array.isArray(fieldValue)) {
          if (relation.type === 'many-to-many') {
            this.setM2mPending(processed, fieldName, []);
            delete processed[fieldName];
          } else {
            processed[fieldName] = [];
          }
          continue;
        }

        const processedArray = [];
        for (const item of fieldValue) {
          if (
            typeof item !== 'object' ||
            item instanceof ObjectId ||
            item instanceof Date
          ) {
            processedArray.push(
              item instanceof ObjectId ? item : new ObjectId(item),
            );
            continue;
          }

          const { _id: itemId, id: itemIdAlt, ...itemData } = item;
          const hasDataToUpdate = Object.keys(itemData).length > 0;

          // A many-to-many slot is a connect list: an item carrying an id links
          // to that record, and any other keys are ignored rather than applied
          // as a nested update. SQL treats the same payload as a pure connect,
          // and updating a referenced record from a connect list would run the
          // target table's mutation guards for what is only a link change.
          if (relation.type === 'many-to-many' && (itemId || itemIdAlt)) {
            const connectId = itemId || itemIdAlt;
            processedArray.push(
              typeof connectId === 'string' ? new ObjectId(connectId) : connectId,
            );
            continue;
          }

          if (!itemId && !itemIdAlt) {
            if (hasDataToUpdate) {
              await checkPolicy(targetCollection, 'create', itemData);
              const inserted = await insertOne(targetCollection, itemData);
              processedArray.push(new ObjectId(inserted._id));
            }
          } else if (hasDataToUpdate) {
            const idToUse = itemId || itemIdAlt;
            const payloadWithId = { ...itemData, _id: idToUse };
            await checkPolicy(targetCollection, 'update', payloadWithId);
            await updateOne(targetCollection, idToUse, itemData);
            processedArray.push(
              typeof idToUse === 'string' ? new ObjectId(idToUse) : idToUse,
            );
          } else {
            const idToUse = itemId || itemIdAlt;
            processedArray.push(
              typeof idToUse === 'string' ? new ObjectId(idToUse) : idToUse,
            );
          }
        }
        if (relation.type === 'many-to-many') {
          this.setM2mPending(processed, fieldName, processedArray);
          delete processed[fieldName];
        } else {
          processed[fieldName] = processedArray;
        }
      }
    }

    return processed;
  }

  private async validateRelationReferences(
    tableName: string,
    data: any,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata?.relations) return;

    const referencesByTarget = new Map<string, Map<string, ObjectId>>();

    for (const relation of metadata.relations) {
      const inputFieldName = relation.propertyName;
      const storedFieldName =
        getMongoStoredRelationField(relation) || inputFieldName;
      const fieldName =
        inputFieldName in data ? inputFieldName : storedFieldName;

      if (!(fieldName in data)) continue;

      const isInverse =
        relation.type === 'one-to-many' ||
        (relation.type === 'one-to-one' &&
          (relation.mappedBy || relation.isInverse));

      if (isInverse) continue;

      const fieldValue = data[fieldName];
      if (fieldValue === null || fieldValue === undefined) continue;

      const targetCollection = relation.targetTableName || relation.targetTable;
      if (!targetCollection) {
        throw new ValidationException(
          `Relation "${relation.propertyName}" does not define a target table.`,
          { tableName, relation: relation.propertyName },
        );
      }

      const ids = this.collectRelationReferenceIds(
        relation,
        fieldValue,
        tableName,
      );
      if (ids.length === 0) continue;

      let targetRefs = referencesByTarget.get(targetCollection);
      if (!targetRefs) {
        targetRefs = new Map<string, ObjectId>();
        referencesByTarget.set(targetCollection, targetRefs);
      }
      for (const id of ids) {
        targetRefs.set(id.toHexString(), id);
      }
    }

    for (const [targetCollection, refs] of referencesByTarget.entries()) {
      const ids = Array.from(refs.values());
      const existing = await getCollection(targetCollection)
        .find({ _id: { $in: ids } } as any, { projection: { _id: 1 } })
        .toArray();
      const existingIds = new Set(
        existing.map((doc: any) => doc._id?.toString()).filter(Boolean),
      );
      const missing = ids
        .map((id) => id.toHexString())
        .filter((id) => !existingIds.has(id));

      if (missing.length > 0) {
        throw new ValidationException(
          `Invalid relation reference: ${missing.length} record(s) not found in "${targetCollection}".`,
          { targetCollection, missingIds: missing },
        );
      }
    }
  }

  private collectRelationReferenceIds(
    relation: any,
    fieldValue: any,
    tableName: string,
  ): ObjectId[] {
    if (['many-to-one', 'one-to-one'].includes(relation.type)) {
      const id = this.extractReferenceId(fieldValue, tableName, relation);
      return id ? [id] : [];
    }

    if (relation.type !== 'many-to-many') return [];
    if (!Array.isArray(fieldValue)) return [];

    const ids: ObjectId[] = [];
    for (const item of fieldValue) {
      const id = this.extractReferenceId(item, tableName, relation);
      if (id) ids.push(id);
    }
    return ids;
  }

  private extractReferenceId(
    value: any,
    tableName: string,
    relation: any,
  ): ObjectId | null {
    if (value === null || value === undefined) return null;

    if (
      typeof value === 'object' &&
      !(value instanceof ObjectId) &&
      !(value instanceof Date) &&
      !Array.isArray(value)
    ) {
      const id = value._id ?? value.id;
      if (id === null || id === undefined) return null;
      return this.toRelationObjectId(id, tableName, relation);
    }

    return this.toRelationObjectId(value, tableName, relation);
  }

  private toRelationObjectId(
    value: any,
    tableName: string,
    relation: any,
  ): ObjectId {
    if (value instanceof ObjectId) return value;
    if (typeof value !== 'string' || !ObjectId.isValid(value)) {
      throw new ValidationException(
        `Invalid relation reference for "${relation.propertyName}".`,
        {
          tableName,
          relation: relation.propertyName,
          value,
        },
      );
    }
    return new ObjectId(value);
  }

  async cleanupInverseRelationsOnDelete(
    tableName: string,
    recordId: ObjectId,
    recordData: any,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);

    if (metadata?.relations) {
      for (const relation of metadata.relations) {
        const onDelete = normalizeRelationOnDelete(relation);
        const fieldName =
          getMongoStoredRelationField(relation) || relation.propertyName;
        const fieldValue = recordData?.[fieldName];
        const targetCollection =
          relation.targetTableName || relation.targetTable;

        if (relation.type === 'many-to-many') {
          await this.applyManyToManyOnDelete(
            tableName,
            relation,
            recordId,
            onDelete,
            getCollection,
          );
          continue;
        }

        if (!relation.mappedBy) {
          continue;
        }

        if (relation.type === 'many-to-one') {
          await this.unlinkManyToOneInverse(
            relation,
            recordId,
            recordData,
            targetCollection,
            getCollection,
          );
          continue;
        }

        if (relation.type === 'one-to-many') {
          await this.applyOneToManyOnDelete(
            relation,
            recordId,
            targetCollection,
            fieldValue,
            onDelete,
            getCollection,
          );
          continue;
        }

        if (relation.type === 'one-to-one') {
          await this.applyOneToOneOnDelete(
            relation,
            recordId,
            targetCollection,
            fieldValue,
            onDelete,
            getCollection,
          );
        }
      }
    }

    await this.cleanupReverseManyToManyOnDelete(
      tableName,
      recordId,
      getCollection,
    );
  }

  private async cleanupReverseManyToManyOnDelete(
    tableName: string,
    recordId: ObjectId,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const allTables = this.runtimeRegistryService.getAllTablesMetadata();
    if (!allTables) return;

    for (const table of allTables) {
      if (table.name === tableName) continue;
      if (!table.relations) continue;

      for (const relation of table.relations) {
        if (relation.type !== 'many-to-many') continue;

        const targetTable = relation.targetTableName || relation.targetTable;
        if (targetTable !== tableName) continue;

        const info = this.resolveJunctionInfo(table.name, relation);
        if (!info) continue;

        await getCollection(info.junctionName).deleteMany({
          [info.otherColumn]: recordId,
        } as any);
      }
    }
  }

  private async isSystemFilterIfApplicable(
    targetCollection: string,
  ): Promise<Record<string, unknown>> {
    const meta =
      this.runtimeRegistryService.lookupTableByName(targetCollection);
    const has = !!meta?.columns?.some(
      (c: { name?: string }) => c.name === 'isSystem',
    );
    return has ? { isSystem: { $ne: true } } : {};
  }

  private async unlinkManyToOneInverse(
    relation: any,
    recordId: ObjectId,
    recordData: any,
    targetCollection: string,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const fieldName =
      getMongoStoredRelationField(relation) || relation.propertyName;
    const mappedBy = relation.mappedBy;
    const raw = recordData?.[fieldName];
    const coll = getCollection(targetCollection);

    if (raw != null && raw !== undefined) {
      let parentId: ObjectId;
      try {
        parentId = raw instanceof ObjectId ? raw : new ObjectId(String(raw));
      } catch {
        return;
      }
      const parent = await coll.findOne({ _id: parentId });
      if (!parent) {
        return;
      }
      if (Array.isArray(parent[mappedBy])) {
        await coll.updateOne({ _id: parentId }, {
          $pull: { [mappedBy]: recordId },
        } as any);
      } else if (
        parent[mappedBy] != null &&
        parent[mappedBy].toString() === recordId.toString()
      ) {
        await coll.updateOne({ _id: parentId }, {
          $unset: { [mappedBy]: '' },
        } as any);
      }
      return;
    }

    const alt = await coll.findOne({ [mappedBy]: recordId } as any);
    if (!alt) {
      return;
    }
    if (Array.isArray(alt[mappedBy])) {
      await coll.updateOne({ _id: alt._id }, {
        $pull: { [mappedBy]: recordId },
      } as any);
    } else if (
      alt[mappedBy] != null &&
      alt[mappedBy].toString() === recordId.toString()
    ) {
      await coll.updateOne({ _id: alt._id }, {
        $unset: { [mappedBy]: '' },
      } as any);
    }
  }

  private async applyOneToManyOnDelete(
    relation: any,
    recordId: ObjectId,
    targetCollection: string,
    fieldValue: any,
    onDelete: TRelationOnDeleteAction,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const mappedBy = relation.mappedBy;
    let targetIds: ObjectId[] = [];
    if (Array.isArray(fieldValue) && fieldValue.length > 0) {
      targetIds = fieldValue.map((v) =>
        v instanceof ObjectId ? v : new ObjectId(v),
      );
    } else {
      const targets = await getCollection(targetCollection)
        .find({ [mappedBy]: recordId } as any, { projection: { _id: 1 } })
        .toArray();
      targetIds = targets.map((t) => t._id);
    }

    if (targetIds.length === 0) {
      return;
    }

    if (onDelete === 'RESTRICT') {
      throw new ValidationException(
        `Cannot delete: related records exist in "${targetCollection}" (${relation.propertyName}, onDelete: RESTRICT).`,
        { relation: relation.propertyName, targetCollection },
      );
    }

    const coll = getCollection(targetCollection);
    const sys = await this.isSystemFilterIfApplicable(targetCollection);

    if (onDelete === 'CASCADE') {
      if (isMetadataTable(targetCollection)) {
        this.logger.warn(
          `[applyOneToManyOnDelete] Blocked cascade to metadata table "${targetCollection}"`,
        );
        return;
      }
      await coll.deleteMany({
        _id: { $in: targetIds },
        ...sys,
      } as any);
      return;
    }

    await coll.updateMany(
      { _id: { $in: targetIds }, ...sys } as any,
      { $set: { [mappedBy]: null } } as any,
    );
  }

  private async applyManyToManyOnDelete(
    tableName: string,
    relation: any,
    recordId: ObjectId,
    onDelete: TRelationOnDeleteAction,
    getCollection: (name: string) => Collection<Document>,
    matchColumnOverride?: string,
  ): Promise<void> {
    const info = this.resolveJunctionInfo(tableName, relation);
    if (!info) return;

    const junctionColl = getCollection(info.junctionName);
    const matchColumn = matchColumnOverride ?? info.selfColumn;

    if (onDelete === 'RESTRICT') {
      const count = await junctionColl.countDocuments({
        [matchColumn]: recordId,
      } as any);
      if (count > 0) {
        const targetCollection =
          relation.targetTableName || relation.targetTable;
        throw new ValidationException(
          `Cannot delete: related records exist in "${targetCollection}" (${relation.propertyName}, onDelete: RESTRICT).`,
          { relation: relation.propertyName, targetCollection },
        );
      }
    }

    await junctionColl.deleteMany({ [matchColumn]: recordId } as any);
  }

  private setM2mPending(
    carrier: any,
    propertyName: string,
    ids: ObjectId[],
  ): void {
    if (!carrier[M2M_PENDING]) {
      carrier[M2M_PENDING] = new Map<string, ObjectId[]>();
    }
    (carrier[M2M_PENDING] as Map<string, ObjectId[]>).set(propertyName, ids);
  }

  getM2mPending(carrier: any): Map<string, ObjectId[]> | null {
    return (carrier?.[M2M_PENDING] as Map<string, ObjectId[]>) || null;
  }

  private resolveJunctionInfo(currentTable: string, relation: any) {
    return resolveMongoJunctionInfo(currentTable, relation);
  }

  async writeM2mJunctionsForInsert(
    tableName: string,
    recordId: ObjectId,
    data: any,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const pending = this.getM2mPending(data);
    if (!pending || pending.size === 0) return;

    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata?.relations) return;

    for (const [propertyName, targetIds] of pending.entries()) {
      const relation = metadata.relations.find(
        (r: any) => r.propertyName === propertyName,
      );
      if (!relation) continue;
      const info = this.resolveJunctionInfo(tableName, relation);
      if (!info) continue;
      if (!targetIds.length) continue;

      const rows = targetIds.map((otherId) => ({
        [info.selfColumn]: recordId,
        [info.otherColumn]: otherId,
      }));

      try {
        await getCollection(info.junctionName).insertMany(rows as any, {
          ordered: false,
        });
      } catch (err: any) {
        if (err?.code !== 11000) throw err;
      }
    }
  }

  async updateInverseRelationsOnInsertMany(
    tableName: string,
    entries: Array<{ recordId: ObjectId; data: any }>,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    if (entries.length === 0) return;

    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata?.relations) return;

    for (const relation of metadata.relations) {
      if (relation.type === 'many-to-many') continue;
      if (!relation.mappedBy) continue;

      const fieldName =
        getMongoStoredRelationField(relation) || relation.propertyName;
      const targetCollection = relation.targetTableName || relation.targetTable;
      if (!targetCollection) continue;

      if (relation.type === 'many-to-one') {
        const grouped = new Map<
          string,
          { targetId: ObjectId; recordIds: ObjectId[] }
        >();
        for (const entry of entries) {
          if (!(fieldName in entry.data)) continue;
          const targetId = this.safeObjectId(entry.data[fieldName]);
          if (!targetId) continue;
          const key = targetId.toHexString();
          const group = grouped.get(key);
          if (group) {
            group.recordIds.push(entry.recordId);
          } else {
            grouped.set(key, { targetId, recordIds: [entry.recordId] });
          }
        }

        for (const group of grouped.values()) {
          await getCollection(targetCollection).updateOne(
            { _id: group.targetId },
            { $addToSet: { [relation.mappedBy]: { $each: group.recordIds } } },
          );
        }
        continue;
      }

      if (relation.type === 'one-to-one') {
        const operations = [];
        for (const entry of entries) {
          if (!(fieldName in entry.data)) continue;
          const targetId = this.safeObjectId(entry.data[fieldName]);
          if (!targetId) continue;
          operations.push({
            updateOne: {
              filter: { _id: targetId },
              update: { $set: { [relation.mappedBy]: entry.recordId } },
            },
          });
        }
        if (operations.length > 0) {
          await getCollection(targetCollection).bulkWrite(operations);
        }
      }
    }
  }

  async writeM2mJunctionsForInsertMany(
    tableName: string,
    entries: Array<{ recordId: ObjectId; data: any }>,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    if (entries.length === 0) return;

    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata?.relations) return;

    const rowsByJunction = new Map<string, any[]>();

    for (const entry of entries) {
      const pending = this.getM2mPending(entry.data);
      if (!pending || pending.size === 0) continue;

      for (const [propertyName, targetIds] of pending.entries()) {
        const relation = metadata.relations.find(
          (r: any) => r.propertyName === propertyName,
        );
        if (!relation) continue;
        const info = this.resolveJunctionInfo(tableName, relation);
        if (!info) continue;
        if (!targetIds.length) continue;

        const rows = rowsByJunction.get(info.junctionName) || [];
        for (const otherId of targetIds) {
          rows.push({
            [info.selfColumn]: entry.recordId,
            [info.otherColumn]: otherId,
          });
        }
        rowsByJunction.set(info.junctionName, rows);
      }
    }

    for (const [junctionName, rows] of rowsByJunction.entries()) {
      if (rows.length === 0) continue;
      try {
        await getCollection(junctionName).insertMany(rows as any, {
          ordered: false,
        });
      } catch (err: any) {
        if (err?.code !== 11000) throw err;
      }
    }
  }

  async writeM2mJunctionsForUpdate(
    tableName: string,
    recordId: ObjectId,
    data: any,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const pending = this.getM2mPending(data);
    if (!pending || pending.size === 0) return;

    const metadata = this.runtimeRegistryService.lookupTableByName(tableName);
    if (!metadata?.relations) return;

    for (const [propertyName, targetIds] of pending.entries()) {
      const relation = metadata.relations.find(
        (r: any) => r.propertyName === propertyName,
      );
      if (!relation) continue;
      const info = this.resolveJunctionInfo(tableName, relation);
      if (!info) continue;

      const junctionColl = getCollection(info.junctionName);

      await junctionColl.deleteMany({ [info.selfColumn]: recordId } as any);

      if (!targetIds.length) continue;

      const rows = targetIds.map((otherId) => ({
        [info.selfColumn]: recordId,
        [info.otherColumn]: otherId,
      }));
      try {
        await junctionColl.insertMany(rows as any, { ordered: false });
      } catch (err: any) {
        if (err?.code !== 11000) throw err;
      }
    }
  }

  private async applyOneToOneOnDelete(
    relation: any,
    recordId: ObjectId,
    targetCollection: string,
    fieldValue: any,
    onDelete: TRelationOnDeleteAction,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const mappedBy = relation.mappedBy;
    const coll = getCollection(targetCollection);

    const inverseDocs = await coll
      .find({ [mappedBy]: recordId } as any, { projection: { _id: 1 } })
      .toArray();

    let ownedChildId: ObjectId | null = null;
    if (fieldValue != null && fieldValue !== undefined) {
      try {
        ownedChildId =
          fieldValue instanceof ObjectId
            ? fieldValue
            : new ObjectId(String(fieldValue));
      } catch {
        ownedChildId = null;
      }
    }

    const hasInverse = inverseDocs.length > 0;
    const hasOwned = !!ownedChildId;

    if (onDelete === 'RESTRICT' && (hasInverse || hasOwned)) {
      throw new ValidationException(
        `Cannot delete: related records exist in "${targetCollection}" (${relation.propertyName}, onDelete: RESTRICT).`,
        { relation: relation.propertyName, targetCollection },
      );
    }

    const sys = await this.isSystemFilterIfApplicable(targetCollection);

    if (onDelete === 'CASCADE') {
      if (isMetadataTable(targetCollection)) {
        this.logger.warn(
          `[applyOneToOneOnDelete] Blocked cascade to metadata table "${targetCollection}"`,
        );
        return;
      }
      const byId = new Map<string, ObjectId>();
      for (const d of inverseDocs) {
        byId.set(d._id.toString(), d._id);
      }
      if (ownedChildId) {
        byId.set(ownedChildId.toString(), ownedChildId);
      }
      for (const id of byId.values()) {
        await coll.deleteOne({ _id: id, ...sys } as any);
      }
      return;
    }

    for (const d of inverseDocs) {
      await coll.updateOne({ _id: d._id }, {
        $unset: { [mappedBy]: '' },
      } as any);
    }
    if (ownedChildId) {
      await coll.updateOne({ _id: ownedChildId }, {
        $unset: { [mappedBy]: '' },
      } as any);
    }
  }

  async clearUniqueFKHolders(
    collectionName: string,
    recordId: ObjectId,
    data: any,
    getCollection: (name: string) => Collection<Document>,
  ): Promise<void> {
    const metadata =
      this.runtimeRegistryService.lookupTableByName(collectionName);
    if (!metadata?.relations) {
      return;
    }

    for (const relation of metadata.relations) {
      if (!['one-to-one', 'many-to-one'].includes(relation.type)) continue;
      if (relation.isInverse || relation.mappedBy) continue;

      const fieldName =
        getMongoStoredRelationField(relation) || relation.propertyName;
      const hasUnique = this.hasUniqueConstraintOnField(metadata, fieldName);

      if (!hasUnique) continue;

      const newValue = data[fieldName];
      if (newValue == null) continue;

      const newId =
        newValue instanceof ObjectId ? newValue : new ObjectId(newValue);

      await getCollection(collectionName).updateMany(
        {
          [fieldName]: newId,
          _id: { $ne: recordId },
        },
        { $set: { [fieldName]: null } },
      );
    }
  }

  private hasUniqueConstraintOnField(
    metadata: any,
    fieldName: string,
  ): boolean {
    if (!metadata?.uniques) return false;

    const uniques = Array.isArray(metadata.uniques)
      ? metadata.uniques
      : Object.values(metadata.uniques || {});

    for (const unique of uniques) {
      const fields = Array.isArray(unique) ? unique : [unique];
      if (fields.length === 1 && fields[0] === fieldName) {
        return true;
      }
    }

    return false;
  }

  private safeObjectId(value: any): ObjectId | null {
    if (value === null || value === undefined) return null;
    if (value instanceof ObjectId) return value;
    if (typeof value === 'object' && value._id) {
      return this.safeObjectId(value._id);
    }
    if (typeof value === 'string' && ObjectId.isValid(value)) {
      return new ObjectId(value);
    }
    return null;
  }
}
