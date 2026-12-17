import { ObjectId } from 'mongodb';
import { describe, expect, it, vi } from 'vitest';
import { MongoTableDeleteService } from '../../src/modules/table-management/services/mongo-table-delete.service';

describe('MongoTableDeleteService', () => {
  it('resolves affectedTables from relation sourceTable/targetTable ObjectIds when names are absent', async () => {
    const secretTableId = new ObjectId();
    const ownerTableId = new ObjectId();

    const find = vi.fn(async ({ table, where }: any) => {
      if (table === 'enfyra_route') return { data: [] };
      if (table === 'enfyra_column') return { data: [] };
      if (table === 'enfyra_relation' && where?.sourceTable) {
        return { data: [] };
      }
      if (table === 'enfyra_relation' && where?.targetTable) {
        return {
          data: [
            {
              _id: new ObjectId(),
              sourceTable: ownerTableId,
              targetTable: secretTableId,
              type: 'many-to-one',
            },
          ],
        };
      }
      return { data: [] };
    });

    const collectionFind = vi.fn(() => ({
      toArray: vi.fn(async () => [
        { _id: ownerTableId, name: 'e2e_enc_owner' },
      ]),
    }));

    const service = new MongoTableDeleteService({
      queryBuilderService: {
        findOne: vi.fn(async ({ table }: any) =>
          table === 'enfyra_table'
            ? { _id: secretTableId, name: 'e2e_enc_secret', isSystem: false }
            : null,
        ),
        find,
        delete: vi.fn(async () => undefined),
      } as any,
      mongoSchemaMigrationService: {
        dropJunctionCollection: vi.fn(async () => undefined),
        dropCollection: vi.fn(async () => undefined),
      } as any,
      mongoPhysicalMigrationService: {} as any,
      mongoService: {
        getDb: () => ({
          collection: () => ({ find: collectionFind }),
        }),
      } as any,
      mongoSchemaMigrationLockService: {} as any,
      metadataCacheService: {} as any,
      runtimeRegistryService: {} as any,
      loggingService: { error: vi.fn() } as any,
      policyService: {
        checkSchemaMigration: vi.fn(async () => ({ allow: true })),
      } as any,
      tableManagementValidationService: {} as any,
      mongoMetadataSnapshotService: {} as any,
    });

    vi.spyOn(service as any, 'runWithSchemaLock').mockImplementation(
      async (_context, callback: any) => callback(),
    );

    const result = await service.delete(secretTableId.toHexString());
    expect(result.affectedTables).toEqual(['e2e_enc_owner']);
    expect(collectionFind).toHaveBeenCalledWith(
      { _id: { $in: [ownerTableId] } },
      { projection: { name: 1 } },
    );
  });
});
