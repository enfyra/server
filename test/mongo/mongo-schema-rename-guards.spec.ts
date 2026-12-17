import { describe, expect, it, vi } from 'vitest';
import { MongoSchemaMigrationService } from '../../src/engines/mongo';
import { MongoTableHandlerService } from '../../src/modules/table-management/services/mongo-table-handler-base.service';

class TestMongoTableHandlerService extends MongoTableHandlerService {
  exposeGetConstraintFieldRenames(oldMetadata: any, body: any) {
    return this.getConstraintFieldRenames(oldMetadata, body);
  }
}

describe('Mongo schema rename ID guards', () => {
  it('does not treat id-less synthetic columns as renamed to new columns while mapping real renames', () => {
    const service = new TestMongoTableHandlerService({} as any);
    const renames = service.exposeGetConstraintFieldRenames(
      {
        columns: [
          { _id: 'col_1', name: 'title' },
          { name: 'createdAt' },
          { name: 'updatedAt' },
        ],
        relations: [
          { _id: 'rel_1', propertyName: 'teacher', foreignKeyColumn: 'teacher' },
          { propertyName: 'syntheticRel' },
        ],
      },
      {
        name: 'courses',
        columns: [
          { id: 'col_1', name: 'headline' },
          { name: 'slug', type: 'string' },
        ],
        relations: [
          { id: 'rel_1', propertyName: 'mentor', type: 'many-to-one' },
          { propertyName: 'newRel', type: 'many-to-one' },
        ],
      },
    );

    expect(Array.from(renames.entries())).toEqual([
      ['title', 'headline'],
      ['teacher', 'mentor'],
    ]);
  });

  it('skips persistMetadataUpdates when adding an id-less column alongside id-less synthetic columns', async () => {
    const updateCalls: any[] = [];
    const schemaDiffService = {
      updateConstraintColumns: vi.fn((groups: any[]) => groups),
    };
    const service = new MongoSchemaMigrationService({
      mongoService: {
        getDb: () => ({
          collection: () => ({
            updateOne: async (...args: any[]) => {
              updateCalls.push(args);
            },
          }),
        }),
      } as any,
      metadataCacheService: {} as any,
      queryBuilderService: {} as any,
      mongoMigrationJournalService: {} as any,
      schemaDiffService: schemaDiffService as any,
      schemaMigrationLockService: {} as any,
    });

    await (service as any).handleMetadataUpdates(
      'posts',
      {
        columns: [
          { _id: 'col_1', name: 'title' },
          { name: 'createdAt' },
          { name: 'updatedAt' },
        ],
        relations: [],
        indexes: [['createdAt'], ['updatedAt']],
        uniques: [],
      },
      {
        columns: [
          { _id: 'col_1', name: 'title' },
          { name: 'slug' },
        ],
        relations: [],
        indexes: [['createdAt'], ['updatedAt']],
        uniques: [],
      },
    );

    expect(schemaDiffService.updateConstraintColumns).not.toHaveBeenCalled();
    expect(updateCalls).toHaveLength(0);
  });
});
