import { describe, expect, it, vi } from 'vitest';
import { RuntimeSchemaTargetAttestorService } from '../../src/modules/table-management/services/runtime-schema-target-attestor.service';
import {
  buildMongoValidationSchema,
  MONGO_VALIDATION_ACTION,
  MONGO_VALIDATION_LEVEL,
} from '../../src/engines/mongo/utils/mongo-validation-schema.util';

describe('RuntimeSchemaTargetAttestorService Mongo validator lookup', () => {
  it('queries listCollections without nameOnly so MongoDB returns options.validator', async () => {
    const columns = [
      {
        name: '_id',
        type: 'objectId',
        isPrimary: true,
        isGenerated: true,
        isNullable: false,
      },
      {
        name: 'name',
        type: 'string',
        isPrimary: false,
        isGenerated: false,
        isNullable: false,
      },
    ];
    const expectedValidator = {
      $jsonSchema: buildMongoValidationSchema(columns),
    };
    const listCollections = vi.fn(
      (_filter: Record<string, unknown>, options?: { nameOnly?: boolean }) => ({
        hasNext: vi.fn(async () => true),
        toArray: vi.fn(async () =>
          options?.nameOnly
            ? [{ name: 'e2e_m_parent', type: 'collection' }]
            : [
                {
                  name: 'e2e_m_parent',
                  type: 'collection',
                  options: {
                    validator: expectedValidator,
                    validationLevel: MONGO_VALIDATION_LEVEL,
                    validationAction: MONGO_VALIDATION_ACTION,
                  },
                },
              ],
        ),
      }),
    );
    const db = {
      listCollections,
      collection: vi.fn(() => ({
        listIndexes: vi.fn(() => ({
          toArray: vi.fn(async () => [
            { name: '_id_', key: { _id: 1 } },
            { name: 'e2e_m_parent_createdAt_idx', key: { createdAt: -1, _id: 1 } },
            { name: 'e2e_m_parent_updatedAt_idx', key: { updatedAt: -1, _id: 1 } },
          ]),
        })),
      })),
    };

    const service = new RuntimeSchemaTargetAttestorService({
      queryBuilderService: { getMongoDb: () => db } as any,
      databaseConfigService: { isMongoDb: () => true } as any,
    });

    await expect(
      service.assertTarget({
        context: {
          operation: 'create',
          tableName: 'e2e_m_parent',
          source: null,
          target: {
            name: 'e2e_m_parent',
            description: '',
            alias: '',
            isSingleRecord: false,
            graphqlEnabled: true,
            validateBody: true,
            columns,
            relations: [],
            uniques: [],
            indexes: [['createdAt'], ['updatedAt']],
          },
          executionTarget: {
            name: 'e2e_m_parent',
            description: '',
            alias: '',
            isSingleRecord: false,
            graphqlEnabled: true,
            validateBody: true,
            columns,
            relations: [],
            uniques: [],
            indexes: [['createdAt'], ['updatedAt']],
          },
        },
      } as any),
    ).resolves.toBeUndefined();

    expect(listCollections).toHaveBeenCalledWith({ name: 'e2e_m_parent' });
  });
});
