import { Long, ObjectId } from 'mongodb';
import { describe, expect, it, vi } from 'vitest';
import { MongoService } from '../../src/engines/mongo';
import { encodeEncryptedFieldPlainValue } from '../../src/shared/utils/encrypted-field.util';

function makeService() {
  const metadata = {
    columns: [
      { name: 'name' },
      { name: 'status' },
      { name: 'createdAt' },
      { name: 'updatedAt' },
    ],
    relations: [],
  };
  const runtimeRegistryService = {
    lookupTableByName: vi.fn(() => metadata),
    getTableMetadata: vi.fn(() => metadata),
  };
  const relationManager = {
    stripInverseRelations: vi.fn(async (_table, data) => data),
    processNestedRelations: vi.fn(async (_table, data) => data),
    clearUniqueFKHolders: vi.fn().mockResolvedValue(undefined),
    updateInverseRelationsOnUpdate: vi.fn().mockResolvedValue(undefined),
    updateInverseRelationsOnInsertMany: vi.fn().mockResolvedValue(undefined),
    writeM2mJunctionsForInsert: vi.fn().mockResolvedValue(undefined),
    writeM2mJunctionsForInsertMany: vi.fn().mockResolvedValue(undefined),
    writeM2mJunctionsForUpdate: vi.fn().mockResolvedValue(undefined),
    cleanupInverseRelationsOnDelete: vi.fn().mockResolvedValue(undefined),
  };
    const collection = {
    insertOne: vi.fn(async () => ({ insertedId: new ObjectId() })),
    insertMany: vi.fn(async () => ({ acknowledged: true })),
    updateOne: vi.fn(async () => ({ matchedCount: 1, modifiedCount: 1 })),
    findOneAndUpdate: vi.fn(async () => ({ _id: new ObjectId(), name: 'updated' })),
    deleteOne: vi.fn(async () => ({ deletedCount: 1 })),
    findOne: vi.fn(async () => ({ _id: new ObjectId(), name: 'old' })),
    countDocuments: vi.fn(async () => 1),
    find: vi.fn(() => ({
      skip: vi.fn().mockReturnThis(),
      limit: vi.fn().mockReturnThis(),
      toArray: vi.fn(async () => [{ name: 'row' }]),
    })),
  };
  const service = new MongoService({
    envService: {} as any,
    databaseConfigService: {} as any,
    runtimeRegistryService: runtimeRegistryService as any,
    mongoRelationManagerService: relationManager as any,
    lazyRef: {} as any,
  });
  vi.spyOn(service, 'collection').mockReturnValue(collection as any);
  return { service, collection, relationManager };
}

describe('MongoHookManagerService integration', () => {
  it('runs hooks around high-level insert/update/delete/select operations', async () => {
    const { service, collection, relationManager } = makeService();
    const events: string[] = [];

    service.getHookManager().addHook('beforeInsert', async (_table, data) => {
      events.push('beforeInsert');
      return { ...data, status: 'draft' };
    });
    service.getHookManager().addHook('afterInsert', async (_table, result) => {
      events.push('afterInsert');
      return { ...result, hooked: true };
    });
    service.getHookManager().addHook('beforeUpdate', async (_table, data) => {
      events.push('beforeUpdate');
      return { ...data, status: 'published' };
    });
    service.getHookManager().addHook('afterUpdate', async (_table, result) => {
      events.push('afterUpdate');
      return result;
    });
    service.getHookManager().addHook('beforeDelete', async (_table, filter) => {
      events.push('beforeDelete');
      return filter;
    });
    service.getHookManager().addHook('afterDelete', async (_table, result) => {
      events.push('afterDelete');
      return result;
    });
    service.getHookManager().addHook('beforeSelect', async (_table, filter) => {
      events.push('beforeSelect');
      return filter;
    });
    service.getHookManager().addHook('afterSelect', async (_table, result) => {
      events.push('afterSelect');
      return result;
    });

    const inserted = await service.insertOne('post', { name: 'hello' });
    await service.updateOne('post', new ObjectId().toHexString(), {
      name: 'updated',
    });
    await service.deleteOne('post', new ObjectId().toHexString());
    await service.find({ tableName: 'post', filter: { status: 'published' } });

    expect(inserted.hooked).toBe(true);
    expect(collection.insertOne).toHaveBeenCalledWith(
      expect.objectContaining({ name: 'hello', status: 'draft' }),
      expect.anything(),
    );
    expect(collection.updateOne).toHaveBeenCalledWith(
      expect.any(Object),
      expect.objectContaining({
        $set: expect.objectContaining({ status: 'published' }),
      }),
      expect.anything(),
    );
    expect(collection.deleteOne).toHaveBeenCalled();
    expect(collection.find).toHaveBeenCalledWith(
      { status: 'published' },
      expect.anything(),
    );
    expect(relationManager.updateInverseRelationsOnUpdate).toHaveBeenCalled();
    expect(relationManager.cleanupInverseRelationsOnDelete).toHaveBeenCalled();
    expect(events).toEqual(
      expect.arrayContaining([
        'beforeInsert',
        'afterInsert',
        'beforeUpdate',
        'afterUpdate',
        'beforeDelete',
        'afterDelete',
        'beforeSelect',
        'afterSelect',
      ]),
    );
  });
});

describe('MongoService native type coercion', () => {
  it('preserves full signed int64 precision from a decimal string', async () => {
    const metadata = {
      columns: [{ name: 'count', type: 'long' }],
      relations: [],
    };
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {
        lookupTableByName: vi.fn(() => metadata),
      } as any,
      mongoRelationManagerService: {} as any,
      lazyRef: {} as any,
    });

    const result = await service.parseJsonFields('native_values', {
      count: '9223372036854775807',
    });

    expect(Long.isLong(result.count)).toBe(true);
    expect(result.count.toString()).toBe('9223372036854775807');
  });
});

describe('MongoService parseResult', () => {
  it('decrypts encrypted columns on rows returned by the query executor', async () => {
    const secret = 'plain-secret';
    const ciphertext = encodeEncryptedFieldPlainValue(secret);
    const metadata = {
      columns: [{ name: '_id' }, { name: 'secret_token', isEncrypted: true }],
      relations: [],
    };
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {
        lookupTableByName: vi.fn(() => metadata),
        getTableMetadata: vi.fn(() => metadata),
      } as any,
      mongoRelationManagerService: {} as any,
      lazyRef: {} as any,
    });

    const decrypted = await service.parseResult(
      [{ _id: 'row-1', secret_token: ciphertext }],
      'secret_table',
    );

    expect(decrypted).toEqual([{ _id: 'row-1', secret_token: secret }]);
  });

  it('passes through results when no table name is supplied', async () => {
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {} as any,
      mongoRelationManagerService: {} as any,
      lazyRef: {} as any,
    });

    const rows = [{ _id: 'row-1' }];
    await expect(service.parseResult(rows, '')).resolves.toBe(rows);
  });

  it('returns the original array reference when there are no encrypted columns or custom hooks', async () => {
    const metadata = {
      columns: [{ name: '_id' }, { name: 'name' }],
      relations: [],
    };
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {
        lookupTableByName: vi.fn(() => metadata),
      } as any,
      mongoRelationManagerService: {} as any,
      lazyRef: {} as any,
    });

    const rows = [{ _id: 'row-1', name: 'plain' }];
    await expect(service.parseResult(rows, 'post')).resolves.toBe(rows);
  });
});

describe('MongoService [P2-8] single-doc saga & write amplification', () => {
  it('detects when single-doc writes and deletes can skip wrapping in a saga', () => {
    const tablesMap = new Map<string, any>([
      ['plain', { name: 'plain', columns: [{ name: 'title' }], relations: [], uniques: [] }],
      [
        'child',
        {
          name: 'child',
          columns: [{ name: 'title' }],
          relations: [{ propertyName: 'author', type: 'many-to-one', targetTable: 'author' }],
          uniques: [],
        },
      ],
      [
        'unique_child',
        {
          name: 'unique_child',
          columns: [{ name: 'title' }],
          relations: [{ propertyName: 'author', type: 'many-to-one', targetTable: 'author' }],
          uniques: [['author']],
        },
      ],
      [
        'inverse_child',
        {
          name: 'inverse_child',
          columns: [{ name: 'title' }],
          relations: [
            { propertyName: 'author', type: 'many-to-one', targetTable: 'author', mappedBy: 'children' },
          ],
          uniques: [],
        },
      ],
      [
        'post',
        {
          name: 'post',
          columns: [{ name: 'title' }],
          relations: [{ propertyName: 'tags', type: 'many-to-many', targetTable: 'tag' }],
          uniques: [],
        },
      ],
      ['tag', { name: 'tag', columns: [{ name: 'name' }], relations: [], uniques: [] }],
    ]);
    const tablesList = [...tablesMap.values()];
    const snapshot = { tables: tablesMap, tablesList };
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {
        getMetadata: vi.fn(() => snapshot),
        lookupTableByName: vi.fn((name: string) => tablesMap.get(name) ?? null),
        getTableMetadata: vi.fn((name: string) => tablesMap.get(name) ?? null),
        getAllTablesMetadata: vi.fn(() => tablesList),
      } as any,
      mongoRelationManagerService: {} as any,
      lazyRef: {} as any,
    });

    expect(service.shouldWrapSingleDocInSaga('plain', { title: 'a' }, false)).toBe(false);
    expect(service.shouldWrapSingleDocInSaga('plain', undefined, true)).toBe(false);
    expect(service.shouldWrapSingleDocInSaga('child', { author: new ObjectId().toHexString() }, false)).toBe(false);
    expect(service.shouldWrapSingleDocInSaga('child', { author: { id: new ObjectId().toHexString() } }, false)).toBe(false);
    expect(service.shouldWrapSingleDocInSaga('child', { author: { name: 'new author' } }, false)).toBe(true);
    expect(service.shouldWrapSingleDocInSaga('unique_child', { author: new ObjectId().toHexString() }, false)).toBe(true);
    expect(service.shouldWrapSingleDocInSaga('inverse_child', { author: new ObjectId().toHexString() }, false)).toBe(true);
    expect(service.shouldWrapSingleDocInSaga('post', { tags: [new ObjectId().toHexString()] }, false)).toBe(true);
    expect(service.shouldWrapSingleDocInSaga('tag', undefined, true)).toBe(true);
    expect(service.shouldWrapSingleDocInSaga('missing_table', { title: 'x' }, false)).toBe(true);

    service.getHookManager().addHook('afterDelete', async (_t, res) => res);
    expect(service.shouldWrapSingleDocInSaga('plain', undefined, true)).toBe(true);
  });

  it('uses findOneAndUpdate without findOne reads on scalar update, and supports returning: false', async () => {
    const { service, collection } = makeService();
    const docId = new ObjectId();
    collection.findOneAndUpdate.mockResolvedValueOnce({
      _id: docId,
      name: 'updated-once',
    });

    const updated = await service.updateOne('post', docId.toHexString(), {
      name: 'updated-once',
    });
    expect(updated).toEqual({ _id: docId, name: 'updated-once' });
    expect(collection.findOne).not.toHaveBeenCalled();
    expect(collection.findOneAndUpdate).toHaveBeenCalledTimes(1);

    await expect(
      service.updateOne('post', docId.toHexString(), { name: 'silent' }, { returning: false }),
    ).resolves.toBeUndefined();
    expect(collection.updateOne).toHaveBeenCalledTimes(1);
    expect(collection.findOneAndUpdate).toHaveBeenCalledTimes(1);
    expect(collection.findOne).not.toHaveBeenCalled();
  });

  it('keeps insertMany fast path when fieldPermissionContext is active and projects _id only on FK check', async () => {
    const authorId = new ObjectId();
    const authorCollection = {
      find: vi.fn(() => ({
        toArray: vi.fn(async () => [{ _id: authorId }]),
      })),
    };
    const postCollection = {
      insertMany: vi.fn(async () => ({ acknowledged: true })),
    };
    const metadata = {
      name: 'post',
      columns: [{ name: 'title', type: 'varchar' }],
      relations: [{ propertyName: 'author', type: 'many-to-one', targetTable: 'author' }],
    };
    const stripInverseRelations = vi.fn();
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {
        lookupTableByName: vi.fn(() => metadata),
        getTableMetadata: vi.fn(() => metadata),
      } as any,
      mongoRelationManagerService: {
        stripInverseRelations,
        updateInverseRelationsOnInsertMany: vi.fn().mockResolvedValue(undefined),
        writeM2mJunctionsForInsertMany: vi.fn().mockResolvedValue(undefined),
      } as any,
      lazyRef: {} as any,
    });
    vi.spyOn(service, 'collection').mockImplementation((name: string) =>
      (name === 'author' ? authorCollection : postCollection) as any,
    );
    const check = vi.fn().mockResolvedValue(undefined);

    const rows = await service.runWithFieldPermissionCheck(check, () =>
      service.insertManyWithCascade('post', [
        { title: 'a', author: authorId.toHexString() },
        { title: 'b', author: authorId.toHexString() },
      ]),
    );

    expect(rows).toHaveLength(2);
    expect(check).toHaveBeenCalledTimes(2);
    expect(stripInverseRelations).not.toHaveBeenCalled();
    expect(postCollection.insertMany).toHaveBeenCalledTimes(1);
    expect(authorCollection.find).toHaveBeenCalledWith(
      { _id: { $in: [authorId] } },
      { projection: { _id: 1 } },
    );
  });
});

describe('MongoService insertManyWithCascade', () => {
  it('uses one insertMany and one batched cascade hook for multiple documents', async () => {
    const { service, collection, relationManager } = makeService();
    const events: string[] = [];

    service.getHookManager().addHook('beforeInsert', async (_table, data) => {
      events.push(`before:${data.name}`);
      return data;
    });
    service
      .getHookManager()
      .addHook('afterInsertMany', async (_table, rows) => {
        events.push(`afterMany:${rows.length}`);
        return rows;
      });

    const rows = await service.insertManyWithCascade('post', [
      { name: 'a' },
      { name: 'b' },
    ]);

    expect(rows).toHaveLength(2);
    expect(collection.insertMany).toHaveBeenCalledTimes(1);
    expect(collection.insertOne).not.toHaveBeenCalled();
    expect(
      relationManager.updateInverseRelationsOnInsertMany,
    ).toHaveBeenCalledTimes(1);
    expect(
      relationManager.writeM2mJunctionsForInsertMany,
    ).toHaveBeenCalledTimes(1);
    expect(
      relationManager.updateInverseRelationsOnUpdate,
    ).not.toHaveBeenCalled();
    expect(events).toEqual(['before:a', 'before:b', 'afterMany:2']);
  });
});
