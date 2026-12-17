import { describe, expect, it, vi } from 'vitest';
import { ValidationException } from '../../src/domain/exceptions';
import { DynamicRepository } from '../../src/modules/dynamic-api';

function makeRepo(
  overrides: Partial<ConstructorParameters<typeof DynamicRepository>[0]> = {},
) {
  const queryBuilderService = {
    getPkField: vi.fn(() => '_id'),
    find: vi.fn().mockResolvedValue({ data: [], count: 0 }),
  };
  const runtimeRegistryService = {
    requireMetadata: vi.fn(() => ({
      version: 1,
      tables: new Map([
        [
          'enfyra_route',
          {
            name: 'enfyra_route',
            columns: [{ name: '_id', isPrimary: true }],
            relations: [],
          },
        ],
      ]),
      tablesList: [],
      timestamp: new Date(),
    })),
    lookupTableByName: vi.fn(() => ({
      name: 'enfyra_route',
      columns: [{ name: '_id', isPrimary: true }],
      relations: [],
    })),
    getMaxQueryDepth: vi.fn(() => 10),
  };
  return new DynamicRepository({
    context: { $query: {} } as any,
    tableName: 'enfyra_route',
    queryBuilderService: queryBuilderService as any,
    tableHandlerService: {} as any,
    policyService: {} as any,
    tableValidationService: {} as any,
    guardValidationService: {} as any,
    runtimeRegistryService: runtimeRegistryService as any,
    eventEmitter: {} as any,
    ...overrides,
  });
}

describe('DynamicRepository route method relations', () => {
  it('preserves schema validation details from table updates', async () => {
    const details = {
      code: 'SCHEMA_INDEX_OVER_UNIQUE_FIELD',
      conflicts: [
        {
          index: ['host'],
          uniqueConstraints: [{ fields: ['host', 'db_name'] }],
        },
      ],
    };
    const repo = makeRepo({
      tableName: 'enfyra_table',
      queryBuilderService: {
        getPkField: vi.fn(() => 'id'),
        getDatabaseType: vi.fn(() => 'postgres'),
        find: vi.fn().mockResolvedValue({ data: [{ id: 93 }], count: 1 }),
      } as any,
      runtimeMetadataSchemaRouterService: {
        updateTable: vi
          .fn()
          .mockRejectedValue(
            new ValidationException('Invalid table schema', details),
          ),
        markActivated: vi.fn().mockResolvedValue(undefined),
      } as any,
      tableValidationService: {
        assertTableValid: vi.fn().mockResolvedValue(undefined),
      } as any,
      policyService: {
        checkMutationSafety: vi.fn().mockResolvedValue({ allowed: true }),
      } as any,
    });
    vi.spyOn(repo as any, 'ensureInit').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'find').mockResolvedValue({
      data: [{ id: 93 }],
      count: 1,
    });
    (repo as any).tableMetadata = { columns: [] };

    await expect(repo.update({ id: 93, data: {} })).rejects.toMatchObject({
      message: 'Invalid table schema',
      details,
    });
  });

  it('strips empty unpublished fields from update payloads', async () => {
    const queryBuilderService = {
      getPkField: vi.fn(() => '_id'),
      find: vi.fn().mockResolvedValue({
        data: [
          {
            _id: 'row-1',
            name: 'existing name',
            secret: 'keep-me',
          },
        ],
        count: 1,
      }),
      update: vi.fn().mockResolvedValue({}),
      runWithPolicy: vi.fn().mockImplementation(async (_policy: any, fn: any) => fn()),
      runWithFieldPermissionCheck: vi
        .fn()
        .mockImplementation(async (_checker: any, fn: any) => fn()),
    };
    const repo = makeRepo({
      queryBuilderService: queryBuilderService as any,
      enforceFieldPermission: true,
      runtimeRegistryService: {
        requireMetadata: vi.fn(() => ({
          version: 1,
          tables: new Map(),
          tablesList: [],
          timestamp: new Date(),
        })),
        lookupTableByName: vi.fn(() => ({
          name: 'enfyra_route',
          columns: [
            { name: '_id', isPrimary: true },
            { name: 'name', isPublished: true },
            { name: 'secret', isPublished: false },
          ],
          relations: [],
        })),
        getFieldPermissionPoliciesFor: vi.fn(() => []),
        getMaxQueryDepth: vi.fn(() => 10),
      } as any,
      tableValidationService: {
        assertTableValid: vi.fn().mockResolvedValue(undefined),
      } as any,
      policyService: {
        checkMutationSafety: vi.fn().mockResolvedValue({ allowed: true }),
      } as any,
    });
    vi.spyOn(repo as any, 'ensureInit').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'reload').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'emitTableMutation').mockImplementation(() => {});
    (repo as any).tableMetadata = {
      columns: [
        { name: '_id', isPrimary: true },
        { name: 'name', isPublished: true },
        { name: 'secret', isPublished: false },
      ],
    };

    await repo.update({
      id: 'row-1',
      data: {
        name: 'updated name',
        secret: null,
      },
    });

    expect(queryBuilderService.update).toHaveBeenCalledWith(
      'enfyra_route',
      'row-1',
      expect.objectContaining({
        name: 'updated name',
      }),
      { returning: false },
    );
    expect(queryBuilderService.update.mock.calls[0][2]).not.toHaveProperty(
      'secret',
    );
  });

  it('keeps non-empty unpublished field values on update', async () => {
    const queryBuilderService = {
      getPkField: vi.fn(() => '_id'),
      find: vi.fn().mockResolvedValue({
        data: [{ _id: 'row-1', name: 'existing', secret: 'old' }],
        count: 1,
      }),
      update: vi.fn().mockResolvedValue({}),
      runWithPolicy: vi.fn().mockImplementation(async (_policy: any, fn: any) => fn()),
    };
    const repo = makeRepo({
      queryBuilderService: queryBuilderService as any,
      tableValidationService: {
        assertTableValid: vi.fn().mockResolvedValue(undefined),
      } as any,
      policyService: {
        checkMutationSafety: vi.fn().mockResolvedValue({ allowed: true }),
      } as any,
    });
    vi.spyOn(repo as any, 'ensureInit').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'reload').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'emitTableMutation').mockImplementation(() => {});
    (repo as any).tableMetadata = {
      columns: [
        { name: '_id', isPrimary: true },
        { name: 'name', isPublished: true },
        { name: 'secret', isPublished: false },
      ],
    };

    await repo.update({
      id: 'row-1',
      data: {
        name: 'updated name',
        secret: 'real-value',
      },
    });

    expect(queryBuilderService.update).toHaveBeenCalledWith(
      'enfyra_route',
      'row-1',
      expect.objectContaining({
        name: 'updated name',
        secret: 'real-value',
      }),
      { returning: false },
    );
  });

  it('keeps boolean false and numeric zero for unpublished fields', async () => {
    const queryBuilderService = {
      getPkField: vi.fn(() => '_id'),
      find: vi.fn().mockResolvedValue({
        data: [
          {
            _id: 'row-1',
            name: 'existing',
            active: true,
            score: 5,
          },
        ],
        count: 1,
      }),
      update: vi.fn().mockResolvedValue({}),
      runWithPolicy: vi.fn().mockImplementation(async (_policy: any, fn: any) => fn()),
    };
    const repo = makeRepo({
      queryBuilderService: queryBuilderService as any,
      tableValidationService: {
        assertTableValid: vi.fn().mockResolvedValue(undefined),
      } as any,
      policyService: {
        checkMutationSafety: vi.fn().mockResolvedValue({ allowed: true }),
      } as any,
    });
    vi.spyOn(repo as any, 'ensureInit').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'reload').mockResolvedValue(undefined);
    vi.spyOn(repo as any, 'emitTableMutation').mockImplementation(() => {});
    (repo as any).tableMetadata = {
      columns: [
        { name: '_id', isPrimary: true },
        { name: 'name', isPublished: true },
        { name: 'active', type: 'boolean', isPublished: false },
        { name: 'score', type: 'int', isPublished: false },
      ],
    };

    await repo.update({
      id: 'row-1',
      data: {
        name: 'updated name',
        active: false,
        score: 0,
      },
    });

    expect(queryBuilderService.update).toHaveBeenCalledWith(
      'enfyra_route',
      'row-1',
      expect.objectContaining({
        name: 'updated name',
        active: false,
        score: 0,
      }),
      { returning: false },
    );
  });

  it('checks existence with a direct find-style filter', async () => {
    const queryBuilderService = {
      getPkField: vi.fn(() => '_id'),
      find: vi.fn().mockResolvedValue({
        data: [{ _id: '507f1f77bcf86cd799439011' }],
        count: 1,
      }),
    };
    const repo = makeRepo({ queryBuilderService: queryBuilderService as any });
    const filter = { path: { _eq: '/health' } };

    await expect(repo.exists(filter)).resolves.toBe(true);

    expect(queryBuilderService.find).toHaveBeenCalledWith(
      expect.objectContaining({
        table: 'enfyra_route',
        filter,
        fields: ['_id'],
        limit: 1,
        unordered: true,
      }),
    );
  });

  it('returns false when no record matches the exists filter', async () => {
    const queryBuilderService = {
      getPkField: vi.fn(() => '_id'),
      find: vi.fn().mockResolvedValue({ data: [], count: 0 }),
    };
    const repo = makeRepo({ queryBuilderService: queryBuilderService as any });

    await expect(repo.exists({ path: { _eq: '/missing' } })).resolves.toBe(
      false,
    );
  });

  it('accepts an exists filter wrapped in a filter property', async () => {
    const queryBuilderService = {
      getPkField: vi.fn(() => '_id'),
      find: vi.fn().mockResolvedValue({ data: [], count: 0 }),
    };
    const repo = makeRepo({ queryBuilderService: queryBuilderService as any });
    const filter = { path: { _eq: '/missing' } };

    await expect(repo.exists({ filter })).resolves.toBe(false);

    expect(queryBuilderService.find).toHaveBeenCalledWith(
      expect.objectContaining({
        filter,
      }),
    );
  });

  it('rejects exists without a filter', async () => {
    const repo = makeRepo();

    await expect(repo.exists()).rejects.toThrow(
      'exists requires a non-empty filter',
    );
  });

  it('rejects exists when the filter contains undefined values', async () => {
    const repo = makeRepo();

    await expect(
      repo.exists({ filter: { email: { _eq: undefined } } }),
    ).rejects.toThrow('exists filter cannot contain undefined values');
  });
});
