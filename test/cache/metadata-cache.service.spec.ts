import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ObjectId } from 'mongodb';
import { MetadataCacheService } from '../../src/engines/cache';
import { DatabaseConfigService } from '../../src/shared/services';

function makeKnex(rowsByTable: Record<string, any[]>) {
  return {
    table: (name: string) => {
      const builder: any = {
        select: async () => rowsByTable[name] ?? [],
        whereIn: async (column: string, values: any[]) => {
          const valueSet = new Set(values.map(String));
          return (rowsByTable[name] ?? []).filter((row: any) =>
            valueSet.has(String(row[column])),
          );
        },
      };
      return builder;
    },
  };
}

function makeService(rowsByTable: Record<string, any[]>, dbType = 'postgres') {
  const getKnexOptions: any[] = [];
  const service = new MetadataCacheService({
    databaseConfigService: { getDbType: () => dbType } as any,
    lazyRef: {
      knexService: {
        getKnex: (options?: any) => {
          getKnexOptions.push(options);
          return makeKnex(rowsByTable);
        },
      },
    } as any,
  }) as MetadataCacheService & { __getKnexOptions: any[] };
  service.__getKnexOptions = getKnexOptions;
  return service;
}

describe('MetadataCacheService', () => {
  beforeEach(() => {
    DatabaseConfigService.overrideForTesting('postgres');
  });

  afterEach(() => {
    DatabaseConfigService.resetForTesting();
  });

  it('builds SQL metadata from stored metadata without physical schema introspection', async () => {
    const service = makeService({
      enfyra_table: [
        { id: 1, name: 'authors', indexes: '[]', uniques: '[]' },
        { id: 2, name: 'posts', indexes: '[]', uniques: '[]' },
      ],
      enfyra_column: [
        {
          id: 10,
          tableId: 1,
          name: 'id',
          type: 'uuid',
          isPrimary: true,
          isGenerated: true,
          isNullable: false,
          isSystem: true,
          isUpdatable: false,
          isPublished: true,
        },
        {
          id: 20,
          tableId: 2,
          name: 'id',
          type: 'int',
          isPrimary: true,
          isGenerated: true,
          isNullable: false,
          isSystem: true,
          isUpdatable: false,
          isPublished: true,
        },
        {
          id: 21,
          tableId: 2,
          name: 'title',
          type: 'varchar',
          isPrimary: false,
          isGenerated: false,
          isNullable: false,
          isSystem: false,
          isUpdatable: true,
          isPublished: true,
        },
      ],
      enfyra_relation: [
        {
          id: 30,
          sourceTableId: 2,
          targetTableId: 1,
          propertyName: 'author',
          type: 'many-to-one',
          isNullable: false,
          isSystem: false,
          isUpdatable: true,
          isPublished: true,
          onDelete: 'CASCADE',
        },
      ],
    });

    const metadata = await service.getMetadata();
    const posts = metadata.tables.get('posts');
    const authors = metadata.tables.get('authors');

    expect(posts).toBeTruthy();
    expect(authors).toBeTruthy();
    expect(posts.relations[0]).toMatchObject({
      propertyName: 'author',
      targetTableName: 'authors',
      foreignKeyColumn: 'authorId',
      isInverse: false,
    });
    expect(posts.columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: 'authorId',
          type: 'uuid',
          isForeignKey: true,
          relationPropertyName: 'author',
          isNullable: false,
        }),
        expect.objectContaining({
          name: 'createdAt',
          type: 'datetime',
          isSystem: true,
          isUpdatable: false,
        }),
        expect.objectContaining({
          name: 'updatedAt',
          type: 'datetime',
          isSystem: true,
          isUpdatable: false,
        }),
      ]),
    );
    expect(authors.columns.map((column: any) => column.name)).toEqual(
      expect.arrayContaining(['createdAt', 'updatedAt']),
    );
    expect(
      service.__getKnexOptions.every((options) => options?.skipMetadataHooks),
    ).toBe(true);
  });

  it('marks explicit FK and timestamp metadata instead of duplicating it', async () => {
    const service = makeService({
      enfyra_table: [
        { id: 1, name: 'authors', indexes: '[]', uniques: '[]' },
        { id: 2, name: 'posts', indexes: '[]', uniques: '[]' },
      ],
      enfyra_column: [
        {
          id: 10,
          tableId: 1,
          name: 'id',
          type: 'int',
          isPrimary: true,
          isGenerated: true,
          isNullable: false,
        },
        {
          id: 20,
          tableId: 2,
          name: 'id',
          type: 'int',
          isPrimary: true,
          isGenerated: true,
          isNullable: false,
        },
        {
          id: 21,
          tableId: 2,
          name: 'authorId',
          type: 'int',
          isNullable: true,
          isUpdatable: true,
          isSystem: false,
        },
        {
          id: 22,
          tableId: 2,
          name: 'createdAt',
          type: 'datetime',
          isNullable: true,
          isUpdatable: true,
          isSystem: false,
        },
      ],
      enfyra_relation: [
        {
          id: 30,
          sourceTableId: 2,
          targetTableId: 1,
          propertyName: 'author',
          type: 'many-to-one',
          isNullable: true,
          isUpdatable: false,
        },
      ],
    });

    const metadata = await service.getMetadata();
    const posts = metadata.tables.get('posts');
    const authorIdColumns = posts.columns.filter(
      (column: any) => column.name === 'authorId',
    );
    const createdAtColumns = posts.columns.filter(
      (column: any) => column.name === 'createdAt',
    );

    expect(authorIdColumns).toHaveLength(1);
    expect(authorIdColumns[0]).toMatchObject({
      isForeignKey: true,
      relationPropertyName: 'author',
      isUpdatable: false,
    });
    expect(createdAtColumns).toHaveLength(1);
    expect(createdAtColumns[0]).toMatchObject({
      isSystem: true,
      isUpdatable: false,
    });
    expect(
      posts.columns.filter((column: any) => column.name === 'updatedAt'),
    ).toHaveLength(1);
  });

  it('resolves inverse FK metadata from existing cache during partial reload', async () => {
    const service = makeService({
      enfyra_table: [{ id: 2, name: 'teachers', indexes: '[]', uniques: '[]' }],
      enfyra_column: [
        { id: 20, tableId: 2, name: 'id', type: 'int', isPrimary: true },
      ],
      enfyra_relation: [
        {
          id: 41,
          sourceTableId: 2,
          targetTableId: 1,
          propertyName: 'mentoredCourses',
          type: 'one-to-many',
          mappedById: 40,
          isNullable: true,
        },
      ],
    });
    (service as any).inMemoryCache = {
      tables: new Map([
        [
          'teachers',
          {
            id: 2,
            name: 'teachers',
            relations: [],
            columns: [],
          },
        ],
        [
          'courses',
          {
            id: 1,
            name: 'courses',
            relations: [
              {
                id: 40,
                sourceTableId: 1,
                targetTableId: 2,
                propertyName: 'mentor',
                type: 'many-to-one',
                foreignKeyColumn: 'teacherId',
                referencedColumn: 'id',
              },
            ],
            columns: [],
          },
        ],
      ]),
      tablesList: [
        {
          id: 2,
          name: 'teachers',
          relations: [],
          columns: [],
        },
        {
          id: 1,
          name: 'courses',
          relations: [
            {
              id: 40,
              sourceTableId: 1,
              targetTableId: 2,
              propertyName: 'mentor',
              type: 'many-to-one',
              foreignKeyColumn: 'teacherId',
              referencedColumn: 'id',
            },
          ],
          columns: [],
        },
      ],
      version: 1,
      timestamp: new Date(),
    };

    await (service as any).applyPartialUpdate({
      table: 'enfyra_table',
      action: 'reload',
      scope: 'partial',
      ids: [2],
      timestamp: Date.now(),
    });

    const teachers = (service as any).inMemoryCache.tables.get('teachers');
    expect(teachers.relations[0]).toMatchObject({
      propertyName: 'mentoredCourses',
      mappedBy: 'mentor',
      foreignKeyColumn: 'teacherId',
      referencedColumn: 'id',
    });
  });

  it('preserves hydrated Mongo inverse relations during repeated unrelated partial reloads', async () => {
    DatabaseConfigService.overrideForTesting('mongodb');
    const service = new MetadataCacheService({
      databaseConfigService: { getDbType: () => 'mongodb' },
      lazyRef: {},
    } as any);
    const owner = {
      _id: 'owner',
      sourceTable: 'a',
      targetTable: 'b',
      propertyName: 'parent',
      type: 'many-to-one',
      mappedBy: null,
      mappedByRelationId: null,
    };
    const inverse = {
      _id: 'inverse',
      sourceTable: 'b',
      targetTable: 'a',
      propertyName: 'children',
      type: 'one-to-many',
      mappedBy: 'parent',
      mappedByRelationId: 'owner',
    };
    const tables = [
      { _id: 'a', name: 'a', columns: [], relations: [owner] },
      { _id: 'b', name: 'b', columns: [], relations: [inverse] },
      { _id: 'c', name: 'c', columns: [], relations: [] },
    ];
    (service as any).inMemoryCache = {
      tables: new Map(tables.map((table) => [table.name, table])),
      tablesList: tables,
      version: 1,
      timestamp: new Date(),
    };
    vi.spyOn(service as any, 'loadTablesByIds').mockImplementation(async () => [
      { _id: 'c', name: 'c', columns: [], relations: [] },
    ]);
    vi.spyOn(service as any, 'loadColumnsByTableIds').mockResolvedValue([]);
    vi.spyOn(service as any, 'loadRelationsBySourceTableIds').mockResolvedValue(
      [],
    );
    for (let i = 0; i < 2; i++) {
      await service.partialReload({
        table: 'enfyra_table',
        action: 'reload',
        scope: 'partial',
        ids: ['c'],
        timestamp: Date.now(),
      });
      expect(
        (await service.getMetadata()).tables.get('b')?.relations[0],
      ).toMatchObject({ mappedBy: 'parent', mappedByRelationId: 'owner' });
      expect(inverse).toMatchObject({
        mappedBy: 'parent',
        mappedByRelationId: 'owner',
      });
    }
  });

  it('retains target primary-key types when only the owning table reloads', async () => {
    const service = makeService({
      enfyra_table: [
        { id: 1, name: 'entries' },
        { id: 2, name: 'subjects' },
      ],
      enfyra_column: [
        { id: 1, tableId: 1, name: 'id', type: 'int', isPrimary: true },
        { id: 2, tableId: 2, name: 'id', type: 'uuid', isPrimary: true },
      ],
      enfyra_relation: [
        {
          id: 3,
          sourceTableId: 1,
          targetTableId: 2,
          propertyName: 'subject',
          type: 'many-to-one',
        },
      ],
    });
    await service.reload();
    await service.partialReload({
      table: 'enfyra_table',
      ids: [1],
      scope: 'partial',
      action: 'reload',
      timestamp: 0,
    });
    expect(
      (await service.getMetadata()).tables
        .get('entries')
        .columns.find((column: any) => column.name === 'subjectId').type,
    ).toBe('uuid');
  });

  it('normalizes Mongo column identities so runtime lookups can key on strings', async () => {
    DatabaseConfigService.overrideForTesting('mongodb');
    const tableId = new ObjectId('000000000000000000000001');
    const columnId = new ObjectId('000000000000000000000002');
    const collections: Record<string, any[]> = {
      enfyra_table: [{ _id: tableId, name: 'items', indexes: [], uniques: [] }],
      enfyra_column: [
        {
          _id: columnId,
          table: tableId,
          name: 'title',
          type: 'varchar',
          isPrimary: false,
          isNullable: true,
          isUpdatable: true,
        },
      ],
      enfyra_relation: [],
    };
    const service = new MetadataCacheService({
      databaseConfigService: { getDbType: () => 'mongodb' } as any,
      lazyRef: {
        mongoService: {
          getDb: () => ({
            collection: (name: string) => ({
              find: () => ({
                toArray: async () => collections[name] ?? [],
              }),
            }),
          }),
        },
      } as any,
    });

    const metadata = await service.getMetadata();
    const items = metadata.tables.get('items');
    const column = items?.columns?.[0];

    expect(column?._id).toBe('000000000000000000000002');
    expect(typeof column?._id).toBe('string');
    expect(items?.columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: 'createdAt',
          type: 'datetime',
          isSystem: true,
          isUpdatable: false,
        }),
        expect.objectContaining({
          name: 'updatedAt',
          type: 'datetime',
          isSystem: true,
          isUpdatable: false,
        }),
      ]),
    );
  });

  it('marks explicit createdAt on MongoDB instead of duplicating synthetic timestamp metadata', async () => {
    DatabaseConfigService.overrideForTesting('mongodb');
    const tableId = new ObjectId('000000000000000000000003');
    const collections: Record<string, any[]> = {
      enfyra_table: [{ _id: tableId, name: 'events', indexes: [], uniques: [] }],
      enfyra_column: [
        {
          _id: new ObjectId('000000000000000000000004'),
          table: tableId,
          name: 'createdAt',
          type: 'datetime',
          isPrimary: false,
          isNullable: true,
          isUpdatable: true,
          isSystem: false,
        },
      ],
      enfyra_relation: [],
    };
    const service = new MetadataCacheService({
      databaseConfigService: { getDbType: () => 'mongodb' } as any,
      lazyRef: {
        mongoService: {
          getDb: () => ({
            collection: (name: string) => ({
              find: () => ({
                toArray: async () => collections[name] ?? [],
              }),
            }),
          }),
        },
      } as any,
    });

    const metadata = await service.getMetadata();
    const cols = metadata.tables.get('events')?.columns ?? [];
    const createdAtCols = cols.filter((c: any) => c.name === 'createdAt');
    expect(createdAtCols).toHaveLength(1);
    expect(createdAtCols[0]).toMatchObject({ isSystem: true, isUpdatable: false });
    expect(cols.filter((c: any) => c.name === 'updatedAt')).toHaveLength(1);
  });

  it('skips repeated shared snapshot fetches while committed generation matches and reloads when generation advances', async () => {
    let generation = '1';
    let version = 100;
    let inScope = false;
    const getSnapshot = vi.fn(async () => ({
      cacheIdentifier: 'metadata',
      version,
      updatedAt: '2026-12-14T00:00:00.000Z',
      data: {
        tables: new Map([['items', { id: version, name: `items_${version}`, columns: [], relations: [] }]]),
        tablesList: [{ id: version, name: `items_${version}`, columns: [], relations: [] }],
        version,
        timestamp: new Date('2026-12-14T00:00:00.000Z'),
      },
    }));
    const readCommittedGeneration = vi.fn(async () => generation);
    const service = new MetadataCacheService({
      databaseConfigService: { getDbType: () => 'postgres' } as any,
      lazyRef: {} as any,
      redisRuntimeCacheStore: {
        isEnabled: () => true,
        hasActiveScope: () => inScope,
        readCommittedGeneration,
        getSnapshot,
      } as any,
    });

    const first = await service.getMetadata();
    const second = await service.getMetadata();
    const third = await service.getMetadata();
    expect(first.version).toBe(100);
    expect(second).toBe(first);
    expect(third).toBe(first);
    expect(getSnapshot).toHaveBeenCalledTimes(1);
    expect(readCommittedGeneration).toHaveBeenCalledTimes(3);

    generation = '2';
    version = 200;
    const fourth = await service.getMetadata();
    expect(fourth.version).toBe(200);
    expect(getSnapshot).toHaveBeenCalledTimes(2);

    const callOrder: string[] = [];
    const orderedStore = {
      isEnabled: () => true,
      hasActiveScope: () => false,
      readCommittedGeneration: async () => {
        callOrder.push('gen');
        return '3';
      },
      getSnapshot: async () => {
        callOrder.push('snap');
        return {
          cacheIdentifier: 'metadata',
          version: 300,
          updatedAt: '2026-12-14T00:00:00.000Z',
          data: {
            tables: new Map(),
            tablesList: [],
            version: 300,
            timestamp: new Date(),
          },
        };
      },
    };
    const orderedService = new MetadataCacheService({
      databaseConfigService: { getDbType: () => 'postgres' } as any,
      lazyRef: {} as any,
      redisRuntimeCacheStore: orderedStore as any,
    });
    await orderedService.getMetadata();
    expect(callOrder).toEqual(['gen', 'snap']);

    inScope = true;
    version = 300;
    const fifth = await service.getMetadata();
    expect(fifth.version).toBe(300);
    expect(getSnapshot).toHaveBeenCalledTimes(3);
  });
});
