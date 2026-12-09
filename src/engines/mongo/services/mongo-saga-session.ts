import { Logger } from '../../../shared/logger';
import type { AggregationCursor } from 'mongodb';
import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { getIoAbortSignal } from '@enfyra/kernel';
import {
  MongoSagaLockService,
  ILockAcquisitionResult,
} from './mongo-saga-lock.service';
import {
  MongoSagaSnapshotService,
  ISagaSnapshot,
  IRollbackResult,
} from './mongo-saga-snapshot.service';
import { MongoService } from './mongo.service';
import { DatabaseException } from '../../../domain/exceptions';
import {
  type ISagaContext,
  type ResolvedSagaOptions,
} from './mongo-saga.types';
import { SagaPlan } from './mongo-saga-plan';

export class MongoSagaSession {
  private readonly logger = new Logger(MongoSagaSession.name);

  constructor(
    public readonly txId: string,
    private readonly lockService: MongoSagaLockService,
    private readonly snapshotService: MongoSagaSnapshotService,
    private readonly mongoService: MongoService,
    private readonly options: ResolvedSagaOptions,
    private readonly context: ISagaContext,
  ) {}

  get purpose(): string | undefined {
    return this.options.purpose;
  }

  get mutationId(): string | undefined {
    return this.options.mutationId;
  }

  private checkDuration(): void {
    const elapsed = Date.now() - this.context.metadata.startedAt.getTime();
    if (elapsed > this.context.metadata.maxDurationMs) {
      throw new DatabaseException(
        `Transaction ${this.txId} exceeded max duration of ${this.context.metadata.maxDurationMs}ms`,
        {
          txId: this.txId,
          elapsed,
          maxDuration: this.context.metadata.maxDurationMs,
        },
      );
    }
  }

  assertWithinMaxDuration(): void {
    this.checkDuration();
  }

  private ioSignal(): any {
    const signal = getIoAbortSignal();
    if (signal?.aborted) throw new Error('Operation aborted');
    return signal ? { signal } : {};
  }

  async createCollection(
    collectionName: string,
    options?: Record<string, unknown>,
  ): Promise<any> {
    this.checkDuration();
    await this.lockCollectionResources([collectionName]);
    const snapshot = await this.snapshotService.createSnapshot(
      this.txId,
      'collection_create',
      collectionName,
      collectionName,
      null,
      { options: options ?? {} },
    );
    this.trackSnapshot(snapshot);
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const collection = await this.mongoService
        .getRawDb()
        .createCollection(collectionName, options);
      await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      return collection;
    } catch (error) {
      await this.snapshotService.markSnapshotFailed(
        snapshot.snapshotId,
        getErrorMessage(error),
      );
      throw error;
    }
  }

  async modifyCollection(
    collectionName: string,
    options: Record<string, unknown>,
  ): Promise<any> {
    this.checkDuration();
    const db = this.mongoService.getRawDb();
    const definition = await db
      .listCollections({ name: collectionName })
      .next();
    if (!definition) {
      throw new Error(`Collection ${collectionName} does not exist`);
    }

    await this.lockCollectionResources([collectionName]);
    const currentOptions = (definition as any).options ?? {};
    const snapshot = await this.snapshotService.createSnapshot(
      this.txId,
      'collection_modify',
      collectionName,
      collectionName,
      // The full option set, not just the validator fields: a rollback can only
      // restore what the snapshot recorded, and `collMod` accepts options beyond
      // validation. The three validator keys carry their effective MongoDB
      // default so an unset value still restores exactly.
      {
        ...currentOptions,
        validator: currentOptions.validator ?? {},
        validationLevel: currentOptions.validationLevel ?? 'strict',
        validationAction: currentOptions.validationAction ?? 'error',
      },
      options,
    );
    this.trackSnapshot(snapshot);
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const result = await db.command({ collMod: collectionName, ...options });
      await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      return result;
    } catch (error) {
      await this.snapshotService.markSnapshotFailed(
        snapshot.snapshotId,
        getErrorMessage(error),
      );
      throw error;
    }
  }

  async dropCollection(collectionName: string): Promise<boolean> {
    this.checkDuration();
    const db = this.mongoService.getRawDb();
    const definition = await db
      .listCollections({ name: collectionName })
      .next();
    if (!definition) return false;

    await this.lockCollectionResources([collectionName]);
    const documents = await db
      .collection(collectionName)
      .find({}, this.ioSignal())
      .toArray();
    const documentSnapshots = await this.snapshotService.createSnapshotsBatch(
      this.txId,
      documents.map((document) => ({
        op: 'delete' as const,
        collection: collectionName,
        documentId: document._id,
        before: document,
        afterPatch: null,
      })),
    );
    const indexes = await db.collection(collectionName).listIndexes().toArray();
    const structureSnapshot = await this.snapshotService.createSnapshot(
      this.txId,
      'collection_drop',
      collectionName,
      collectionName,
      {
        options: (definition as any).options ?? {},
        indexes,
      },
      null,
    );
    this.context.snapshots.push(...documentSnapshots, structureSnapshot);

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const dropped = await db.dropCollection(collectionName);
      await this.snapshotService.markSnapshotsBatchCompleted(
        documentSnapshots.map((snapshot) => snapshot.snapshotId),
      );
      await this.snapshotService.markSnapshotCompleted(
        structureSnapshot.snapshotId,
      );
      return dropped;
    } catch (error) {
      const message = getErrorMessage(error);
      await this.snapshotService.markSnapshotsBatchFailed(
        documentSnapshots.map((snapshot) => snapshot.snapshotId),
        message,
      );
      await this.snapshotService.markSnapshotFailed(
        structureSnapshot.snapshotId,
        message,
      );
      throw error;
    }
  }

  async renameCollection(from: string, to: string): Promise<any> {
    this.checkDuration();
    await this.lockCollectionResources([from, to]);
    const snapshot = await this.snapshotService.createSnapshot(
      this.txId,
      'collection_rename',
      from,
      from,
      { from },
      { to },
    );
    this.trackSnapshot(snapshot);
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const renamed = await this.mongoService
        .getRawDb()
        .collection(from)
        .rename(to);
      await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      return renamed;
    } catch (error) {
      await this.snapshotService.markSnapshotFailed(
        snapshot.snapshotId,
        getErrorMessage(error),
      );
      throw error;
    }
  }

  async createIndex(
    collectionName: string,
    keys: Record<string, unknown>,
    options?: Record<string, unknown>,
  ): Promise<string> {
    this.checkDuration();
    await this.lockCollectionResources([collectionName]);
    const db = this.mongoService.getRawDb();
    if (!(await db.listCollections({ name: collectionName }).hasNext())) {
      await this.createCollection(collectionName);
    }
    const collection = db.collection(collectionName);
    const name = String(
      options?.name ??
        Object.entries(keys)
          .map(([field, direction]) => `${field}_${direction}`)
          .join('_'),
    );
    const existing = await collection.indexExists(name);
    if (existing) return name;
    const snapshot = await this.snapshotService.createSnapshot(
      this.txId,
      'index_create',
      collectionName,
      name,
      null,
      { name, keys, options: options ?? {} },
    );
    this.trackSnapshot(snapshot);
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const createdName = await collection.createIndex(keys as any, options);
      snapshot.afterPatch.name = createdName;
      await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      return createdName;
    } catch (error) {
      await this.snapshotService.markSnapshotFailed(
        snapshot.snapshotId,
        getErrorMessage(error),
      );
      throw error;
    }
  }

  async dropIndex(collectionName: string, indexName: string): Promise<void> {
    this.checkDuration();
    await this.lockCollectionResources([collectionName]);
    const collection = this.mongoService.getRawDb().collection(collectionName);
    const index = (await collection.listIndexes().toArray()).find(
      (candidate) => candidate.name === indexName,
    );
    if (!index) return;
    const snapshot = await this.snapshotService.createSnapshot(
      this.txId,
      'index_drop',
      collectionName,
      indexName,
      index,
      null,
    );
    this.trackSnapshot(snapshot);
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      await collection.dropIndex(indexName);
      await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
    } catch (error) {
      await this.snapshotService.markSnapshotFailed(
        snapshot.snapshotId,
        getErrorMessage(error),
      );
      throw error;
    }
  }

  private async lockCollectionResources(names: string[]): Promise<void> {
    const result = await this.lockService.acquireLocks(
      this.txId,
      names.map((name) => ({
        type: '__collection__',
        id: name,
        mode: 'write' as const,
      })),
    );
    if (!result.success) {
      throw new DatabaseException('Cannot acquire collection migration lock', {
        txId: this.txId,
        collections: names,
        failedLocks: result.failedLocks,
      });
    }
  }

  aggregate(
    collectionName: string,
    pipeline: any[],
    options?: Record<string, unknown>,
  ): AggregationCursor {
    this.checkDuration();
    const collection = this.mongoService.getRawDb().collection(collectionName);
    return collection.aggregate(pipeline, { ...options, ...this.ioSignal() });
  }

  async countDocuments(collectionName: string, filter?: any): Promise<number> {
    this.checkDuration();
    const collection = this.mongoService.getRawDb().collection(collectionName);
    return collection.countDocuments(filter || {}, this.ioSignal());
  }

  private trackSnapshot(snapshot: ISagaSnapshot): void {
    this.context.snapshots.push(snapshot);
  }

  async lockResources(
    resources: Array<{ type: string; id: string; mode: 'read' | 'write' }>,
  ): Promise<ILockAcquisitionResult> {
    return this.lockService.acquireLocks(this.txId, resources, {
      waitTimeout: this.options.waitTimeout,
      maxRetries: this.options.maxRetries,
    });
  }

  async insertOne(
    collectionName: string,
    data: any,
    options?: { skipLogging?: boolean },
  ): Promise<any> {
    this.checkDuration();

    const predictedId = new ObjectId();
    const resourceKey = `${collectionName}:${predictedId.toString()}`;

    const lockResult = await this.lockService.acquireLocks(this.txId, [
      { type: collectionName, id: predictedId.toString(), mode: 'write' },
    ]);

    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire lock for insert on ${collectionName}`,
        {
          txId: this.txId,
          resource: resourceKey,
          failedLocks: lockResult.failedLocks,
        },
      );
    }

    let snapshot: ISagaSnapshot | undefined;

    if (!options?.skipLogging) {
      snapshot = await this.snapshotService.createSnapshot(
        this.txId,
        'insert',
        collectionName,
        predictedId,
        null,
        data,
      );
      this.trackSnapshot(snapshot);
    }

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const collection = this.mongoService
        .getRawDb()
        .collection(collectionName);
      await collection.insertOne(
        {
          ...data,
          _id: predictedId,
        },
        this.ioSignal(),
      );

      if (snapshot) {
        await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      }

      return {
        ...data,
        _id: predictedId,
        id: predictedId.toString(),
      };
    } catch (error) {
      if (snapshot) {
        await this.snapshotService.markSnapshotFailed(
          snapshot.snapshotId,
          getErrorMessage(error),
        );
      }
      throw error;
    }
  }

  async updateOne(
    collectionName: string,
    id: string | ObjectId,
    data: any,
    options?: { skipLogging?: boolean; skipInverseRelations?: boolean },
  ): Promise<any> {
    this.checkDuration();

    const objectId = typeof id === 'string' ? new ObjectId(id) : id;
    const idString = objectId.toString();
    const resourceKey = `${collectionName}:${idString}`;

    const lockResult = await this.lockService.acquireLocks(this.txId, [
      { type: collectionName, id: idString, mode: 'write' },
    ]);

    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire lock for update on ${collectionName}:${idString}`,
        {
          txId: this.txId,
          resource: resourceKey,
          failedLocks: lockResult.failedLocks,
        },
      );
    }

    const collection = this.mongoService.getRawDb().collection(collectionName);
    const oldDoc = await collection.findOne({ _id: objectId }, this.ioSignal());

    if (!oldDoc) {
      throw new DatabaseException(
        `Document not found: ${collectionName}:${idString}`,
        {
          collection: collectionName,
          id: idString,
        },
      );
    }

    let snapshot: ISagaSnapshot | undefined;

    if (!options?.skipLogging) {
      snapshot = await this.snapshotService.createSnapshot(
        this.txId,
        'update',
        collectionName,
        objectId,
        oldDoc,
        data,
      );
      this.trackSnapshot(snapshot);
    }

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      await collection.updateOne(
        { _id: objectId },
        { $set: data },
        this.ioSignal(),
      );

      if (snapshot) {
        await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      }

      return collection.findOne({ _id: objectId }, this.ioSignal());
    } catch (error) {
      if (snapshot) {
        await this.snapshotService.markSnapshotFailed(
          snapshot.snapshotId,
          getErrorMessage(error),
        );
      }
      throw error;
    }
  }

  async updateOneByFilter(
    collectionName: string,
    filter: any,
    update: any,
    options?: { skipLogging?: boolean },
  ): Promise<any> {
    this.checkDuration();

    const collection = this.mongoService.getRawDb().collection(collectionName);
    const oldDoc = await collection.findOne(filter, this.ioSignal());
    if (!oldDoc) {
      return {
        acknowledged: true,
        matchedCount: 0,
        modifiedCount: 0,
        upsertedCount: 0,
      };
    }
    const idString = oldDoc._id.toString();
    const lockResult = await this.lockService.acquireLocks(this.txId, [
      { type: collectionName, id: idString, mode: 'write' },
    ]);
    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire lock for update on ${collectionName}:${idString}`,
        {
          txId: this.txId,
          resource: `${collectionName}:${idString}`,
          failedLocks: lockResult.failedLocks,
        },
      );
    }
    let snapshot: ISagaSnapshot | undefined;
    if (!options?.skipLogging) {
      snapshot = await this.snapshotService.createSnapshot(
        this.txId,
        'update',
        collectionName,
        oldDoc._id,
        oldDoc,
        update,
      );
      this.trackSnapshot(snapshot);
    }
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      let payload: any;
      if (Array.isArray(update)) {
        payload = update;
      } else if (!update || typeof update !== 'object') {
        payload = {};
      } else {
        const keys = Object.keys(update);
        const operatorOnly =
          keys.length > 0 && keys.every((k) => k.startsWith('$'));
        if (operatorOnly) {
          payload = { ...update };
        } else {
          payload = { $set: update };
        }
      }
      const result = await collection.updateOne(
        filter,
        payload,
        this.ioSignal(),
      );

      if (snapshot) {
        await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      }
      return result;
    } catch (error) {
      if (snapshot) {
        await this.snapshotService.markSnapshotFailed(
          snapshot.snapshotId,
          getErrorMessage(error),
        );
      }
      throw error;
    }
  }

  async updateManyByFilter(
    collectionName: string,
    filter: any,
    update: any,
    options?: { skipLogging?: boolean },
  ): Promise<any> {
    this.checkDuration();

    const collection = this.mongoService.getRawDb().collection(collectionName);
    const cursor = collection.find(filter || {}, this.ioSignal());
    let modified = 0;
    let matched = 0;
    for await (const d of cursor) {
      matched++;
      if (matched % 200 === 0) {
        this.checkDuration();
      }
      const r = await this.updateOneByFilter(
        collectionName,
        { _id: d._id },
        update,
        options,
      );
      modified += r.modifiedCount || 0;
    }
    return {
      acknowledged: true,
      matchedCount: matched,
      modifiedCount: modified,
    };
  }

  async deleteOne(
    collectionName: string,
    id: string | ObjectId,
    options?: { skipLogging?: boolean },
  ): Promise<boolean> {
    this.checkDuration();

    const objectId = typeof id === 'string' ? new ObjectId(id) : id;
    const idString = objectId.toString();

    const lockResult = await this.lockService.acquireLocks(this.txId, [
      { type: collectionName, id: idString, mode: 'write' },
    ]);

    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire lock for delete on ${collectionName}:${idString}`,
        {
          txId: this.txId,
          failedLocks: lockResult.failedLocks,
        },
      );
    }

    const collection = this.mongoService.getRawDb().collection(collectionName);
    const oldDoc = await collection.findOne({ _id: objectId }, this.ioSignal());

    if (!oldDoc) {
      return false;
    }

    let snapshot: ISagaSnapshot | undefined;

    if (!options?.skipLogging) {
      snapshot = await this.snapshotService.createSnapshot(
        this.txId,
        'delete',
        collectionName,
        objectId,
        oldDoc,
        null,
      );
      this.trackSnapshot(snapshot);
    }

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const result = await collection.deleteOne(
        { _id: objectId },
        this.ioSignal(),
      );

      if (snapshot) {
        await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      }

      return result.deletedCount > 0;
    } catch (error) {
      if (snapshot) {
        await this.snapshotService.markSnapshotFailed(
          snapshot.snapshotId,
          getErrorMessage(error),
        );
      }
      throw error;
    }
  }

  async replaceOneByFilter(
    collectionName: string,
    filter: any,
    replacement: any,
    options?: { upsert?: boolean; skipLogging?: boolean },
  ): Promise<any> {
    this.checkDuration();
    const collection = this.mongoService.getRawDb().collection(collectionName);
    const oldDoc = await collection.findOne(filter, this.ioSignal());
    if (!oldDoc) {
      if (!options?.upsert) {
        return {
          acknowledged: true,
          matchedCount: 0,
          modifiedCount: 0,
          upsertedCount: 0,
        };
      }
      const inserted = await this.insertOne(
        collectionName,
        replacement,
        options.skipLogging === undefined
          ? {}
          : { skipLogging: options.skipLogging },
      );
      return {
        acknowledged: true,
        matchedCount: 0,
        modifiedCount: 0,
        upsertedCount: 1,
        upsertedId: inserted._id,
      };
    }

    const idString = oldDoc._id.toString();
    const lockResult = await this.lockService.acquireLocks(this.txId, [
      { type: collectionName, id: idString, mode: 'write' },
    ]);
    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire lock for replace on ${collectionName}:${idString}`,
        { txId: this.txId, failedLocks: lockResult.failedLocks },
      );
    }

    let snapshot: ISagaSnapshot | undefined;
    if (!options?.skipLogging) {
      snapshot = await this.snapshotService.createSnapshot(
        this.txId,
        'update',
        collectionName,
        oldDoc._id,
        oldDoc,
        replacement,
      );
      this.trackSnapshot(snapshot);
    }
    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const result = await collection.replaceOne(
        { _id: oldDoc._id },
        { ...replacement, _id: oldDoc._id },
        this.ioSignal(),
      );
      if (snapshot) {
        await this.snapshotService.markSnapshotCompleted(snapshot.snapshotId);
      }
      return result;
    } catch (error) {
      if (snapshot) {
        await this.snapshotService.markSnapshotFailed(
          snapshot.snapshotId,
          getErrorMessage(error),
        );
      }
      throw error;
    }
  }

  async findOne(
    collectionName: string,
    filter: any,
    options?: { useConsistentRead?: boolean },
  ): Promise<any> {
    const collection = this.mongoService.getRawDb().collection(collectionName);

    if (options?.useConsistentRead && filter._id) {
      const id =
        typeof filter._id === 'string' ? new ObjectId(filter._id) : filter._id;
      const lockResult = await this.lockService.acquireReadLocks(this.txId, [
        { type: collectionName, id: id.toString() },
      ]);
      if (!lockResult.success) {
        throw new DatabaseException(
          `Cannot acquire read lock on ${collectionName}:${id}`,
          {
            txId: this.txId,
            failedLocks: lockResult.failedLocks,
          },
        );
      }
    }

    const doc = await collection.findOne(filter, this.ioSignal());
    return doc;
  }

  async find(
    collectionName: string,
    filter?: any,
    options?: {
      limit?: number;
      skip?: number;
      sort?: any;
      projection?: any;
      useConsistentRead?: boolean;
    },
  ): Promise<any[]> {
    const collection = this.mongoService.getRawDb().collection(collectionName);

    let cursor = collection.find(filter || {}, this.ioSignal());
    if (options?.sort) cursor = cursor.sort(options.sort);
    if (options?.projection) cursor = cursor.project(options.projection);
    if (options?.skip) cursor = cursor.skip(options.skip);
    if (options?.limit) cursor = cursor.limit(options.limit);

    const docs = await cursor.toArray();

    if (options?.useConsistentRead && docs.length > 0) {
      const ids = docs.map((d) => d._id.toString());
      const lockResult = await this.lockService.acquireReadLocks(
        this.txId,
        ids.map((id) => ({ type: collectionName, id })),
      );

      if (!lockResult.success) {
        throw new DatabaseException(
          `Cannot acquire read locks on ${collectionName}`,
          {
            txId: this.txId,
            failedLocks: lockResult.failedLocks,
          },
        );
      }

      const reDocs = await collection
        .find({ _id: { $in: docs.map((d) => d._id) } }, this.ioSignal())
        .toArray();
      return reDocs;
    }

    return docs;
  }

  async createCheckpoint(description?: string): Promise<string> {
    return this.snapshotService.createCheckpoint(this.txId, description);
  }

  async rollbackToCheckpoint(checkpointId: string): Promise<IRollbackResult> {
    return this.snapshotService.rollbackToCheckpoint(this.txId, checkpointId);
  }

  async getStats() {
    return this.snapshotService.getTransactionStats(this.txId);
  }

  async insertMany(
    collectionName: string,
    documents: any[],
    options?: { skipLogging?: boolean; ordered?: boolean },
  ): Promise<any[]> {
    this.checkDuration();

    if (documents.length === 0) {
      return [];
    }

    const documentIds = documents.map((doc) => {
      if (doc?._id instanceof ObjectId) {
        return doc._id;
      }
      if (typeof doc?._id === 'string' && ObjectId.isValid(doc._id)) {
        return new ObjectId(doc._id);
      }
      return new ObjectId();
    });
    const lockResources = documentIds.map((id) => ({
      type: collectionName,
      id: id.toString(),
      mode: 'write' as const,
    }));

    const lockStart = performance.now();
    const lockResult = await this.lockService.acquireLocks(
      this.txId,
      lockResources,
    );
    this.mongoService.traceSaga('saga_insert_many_locks', {
      txId: this.txId,
      collectionName,
      count: documents.length,
      durationMs: Math.round(performance.now() - lockStart),
    });

    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire locks for batch insert on ${collectionName}`,
        {
          txId: this.txId,
          failedLocks: lockResult.failedLocks,
        },
      );
    }

    const docsWithIds = documents.map((doc, index) => ({
      ...doc,
      _id: documentIds[index],
    }));

    let snapshots: ISagaSnapshot[] = [];

    if (!options?.skipLogging) {
      const snapshotStart = performance.now();
      snapshots = await this.snapshotService.createSnapshotsBatch(
        this.txId,
        docsWithIds.map((doc) => ({
          op: 'insert',
          collection: collectionName,
          documentId: doc._id,
          before: null,
          afterPatch: doc,
        })),
      );
      for (const snapshot of snapshots) {
        this.trackSnapshot(snapshot);
      }
      this.mongoService.traceSaga('saga_insert_many_snapshots', {
        txId: this.txId,
        collectionName,
        count: snapshots.length,
        durationMs: Math.round(performance.now() - snapshotStart),
      });
    }

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const collection = this.mongoService
        .getRawDb()
        .collection(collectionName);
      const insertStart = performance.now();
      await collection.insertMany(docsWithIds, {
        ordered: options?.ordered ?? true,
        ...this.ioSignal(),
      });
      this.mongoService.traceSaga('saga_insert_many_raw_insert', {
        txId: this.txId,
        collectionName,
        count: docsWithIds.length,
        durationMs: Math.round(performance.now() - insertStart),
      });

      return docsWithIds.map((doc) => ({
        ...doc,
        id: doc._id.toString(),
      }));
    } catch (error) {
      throw error;
    }
  }

  async updateMany(
    collectionName: string,
    updates: Array<{ id: string | ObjectId; data: any }>,
    options?: { skipLogging?: boolean; skipInverseRelations?: boolean },
  ): Promise<any[]> {
    this.checkDuration();

    if (updates.length === 0) {
      return [];
    }

    const normalizedUpdates = updates.map((update) => ({
      id: typeof update.id === 'string' ? new ObjectId(update.id) : update.id,
      data: update.data,
    }));
    const objectIds = normalizedUpdates.map((update) => update.id);
    const lockResources = objectIds.map((id) => ({
      type: collectionName,
      id: id.toString(),
      mode: 'write' as const,
    }));

    const lockResult = await this.lockService.acquireLocks(
      this.txId,
      lockResources,
    );

    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire locks for batch update on ${collectionName}`,
        {
          txId: this.txId,
          failedLocks: lockResult.failedLocks,
        },
      );
    }

    const collection = this.mongoService.getRawDb().collection(collectionName);

    const oldDocs = await collection
      .find({ _id: { $in: objectIds } }, this.ioSignal())
      .toArray();
    const oldDocMap = new Map(oldDocs.map((d) => [d._id.toString(), d]));

    const snapshots: ISagaSnapshot[] = [];

    if (!options?.skipLogging) {
      for (const update of normalizedUpdates) {
        const oldDoc = oldDocMap.get(update.id.toString()) || null;
        const entry = await this.snapshotService.createSnapshot(
          this.txId,
          'update',
          collectionName,
          update.id,
          oldDoc,
          update.data,
        );
        snapshots.push(entry);
        this.trackSnapshot(entry);
      }
    }

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const bulkOps = normalizedUpdates.map((update) => ({
        updateOne: {
          filter: { _id: update.id },
          update: { $set: update.data },
        },
      }));

      await collection.bulkWrite(bulkOps, {
        ordered: true,
        ...this.ioSignal(),
      });

      if (snapshots.length > 0) {
        await Promise.all(
          snapshots.map((entry) =>
            this.snapshotService.markSnapshotCompleted(entry.snapshotId),
          ),
        );
      }

      const results = await collection
        .find({ _id: { $in: objectIds } }, this.ioSignal())
        .toArray();
      return results;
    } catch (error) {
      if (snapshots.length > 0) {
        await Promise.all(
          snapshots.map((entry) =>
            this.snapshotService.markSnapshotFailed(
              entry.snapshotId,
              getErrorMessage(error),
            ),
          ),
        );
      }
      throw error;
    }
  }

  async deleteMany(
    collectionName: string,
    ids: Array<string | ObjectId>,
    options?: { skipLogging?: boolean },
  ): Promise<{ deletedCount: number; deletedIds: string[] }> {
    this.checkDuration();

    if (ids.length === 0) {
      return { deletedCount: 0, deletedIds: [] };
    }

    const objectIds = ids.map((id) =>
      typeof id === 'string' ? new ObjectId(id) : id,
    );
    const lockResources = objectIds.map((id) => ({
      type: collectionName,
      id: id.toString(),
      mode: 'write' as const,
    }));

    const lockResult = await this.lockService.acquireLocks(
      this.txId,
      lockResources,
    );

    if (!lockResult.success) {
      throw new DatabaseException(
        `Cannot acquire locks for batch delete on ${collectionName}`,
        {
          txId: this.txId,
          failedLocks: lockResult.failedLocks,
        },
      );
    }

    const collection = this.mongoService.getRawDb().collection(collectionName);
    const oldDocs = await collection
      .find({ _id: { $in: objectIds } }, this.ioSignal())
      .toArray();

    if (oldDocs.length === 0) {
      return { deletedCount: 0, deletedIds: [] };
    }

    const snapshots: ISagaSnapshot[] = [];

    if (!options?.skipLogging) {
      for (const oldDoc of oldDocs) {
        const entry = await this.snapshotService.createSnapshot(
          this.txId,
          'delete',
          collectionName,
          oldDoc._id,
          oldDoc,
          null,
        );
        snapshots.push(entry);
        this.trackSnapshot(entry);
      }
    }

    const idsToDelete = oldDocs.map((d) => d._id);

    try {
      await this.lockService.assertTransactionOwnership(this.txId);
      const result = await collection.deleteMany(
        { _id: { $in: idsToDelete } },
        this.ioSignal(),
      );

      if (snapshots.length > 0) {
        await Promise.all(
          snapshots.map((entry) =>
            this.snapshotService.markSnapshotCompleted(entry.snapshotId),
          ),
        );
      }

      return {
        deletedCount: result.deletedCount || 0,
        deletedIds: idsToDelete.map((id) => id.toString()),
      };
    } catch (error) {
      if (snapshots.length > 0) {
        await Promise.all(
          snapshots.map((entry) =>
            this.snapshotService.markSnapshotFailed(
              entry.snapshotId,
              getErrorMessage(error),
            ),
          ),
        );
      }
      throw error;
    }
  }

  async parallelRead(
    reads: Array<{
      collection: string;
      filter: any;
      projection?: any;
    }>,
  ): Promise<any[]> {
    const promises = reads.map((read) =>
      this.mongoService
        .getRawDb()
        .collection(read.collection)
        .findOne(read.filter, {
          projection: read.projection,
          ...this.ioSignal(),
        })
        .then((doc) => doc),
    );

    return Promise.all(promises);
  }

  createSagaPlan(): SagaPlan {
    return new SagaPlan(
      this.txId,
      this.lockService,
      this.snapshotService,
      this.mongoService,
      this.options,
      this.context,
    );
  }
}
