import { describe, expect, it, vi } from 'vitest';
import { DynamicBatchCreationService } from '../../src/modules/dynamic-api/services/dynamic-batch-creation.service';

function createService(routerHandles = false) {
  const mutationPreparationService = {
    prepareCreateBody: vi.fn(async (row: Record<string, unknown>) => row),
  };
  const queryBuilderService = {
    insert: vi.fn().mockResolvedValue(undefined),
  };
  const mutationAuthorizationService = {
    resolveDirectFieldPolicy: vi.fn().mockResolvedValue(undefined),
  };
  const tableValidationService = {
    assertTableValid: vi.fn().mockResolvedValue(undefined),
  };
  const runtimeMetadataSchemaRouterService = {
    handles: vi.fn(() => routerHandles),
  };
  const service = new DynamicBatchCreationService(
    mutationPreparationService as never,
    mutationAuthorizationService as never,
    tableValidationService as never,
    { getStrategy: vi.fn(() => ({ kind: 'generic' })) } as never,
    runtimeMetadataSchemaRouterService as never,
    queryBuilderService as never,
  );

  return {
    mutationAuthorizationService,
    mutationPreparationService,
    queryBuilderService,
    runtimeMetadataSchemaRouterService,
    service,
    tableValidationService,
  };
}

describe('DynamicBatchCreationService', () => {
  it('rejects batch create for schema-routed tables before preparing rows', async () => {
    const { service, mutationPreparationService, queryBuilderService } =
      createService(true);

    await expect(
      service.createBatch('enfyra_column', {}, [{ name: 'slug' }]),
    ).rejects.toThrow(/Batch create is not supported/);

    expect(mutationPreparationService.prepareCreateBody).not.toHaveBeenCalled();
    expect(queryBuilderService.insert).not.toHaveBeenCalled();
  });

  it('rejects invalid temporal values before enqueueing any row', async () => {
    const { service, queryBuilderService } = createService();
    await expect(service.createBatch('events', { columns: [{ name: 'day', type: 'date' }, { name: 'occurredAt', type: 'datetime' }] }, [
      { day: '2024-02-29', occurredAt: '2026-10-27T00:00:00Z' },
      { day: '2024-02-30', occurredAt: '2026-10-27T00:00:00Z' },
    ])).rejects.toThrow(/calendar date/);
    expect(queryBuilderService.insert).not.toHaveBeenCalled();
  });

  it('prepares every row before inserting it in batch mode', async () => {
    const {
      service,
      mutationAuthorizationService,
      mutationPreparationService,
      queryBuilderService,
      tableValidationService,
    } = createService();
    mutationPreparationService.prepareCreateBody.mockImplementation(
      async (row: Record<string, unknown>) => ({ ...row, normalized: true }),
    );

    await expect(
      service.createBatch('enfyra_route', {}, [{ name: 'a' }, { name: 'b' }]),
    ).resolves.toEqual({ accepted: true, batch: true, count: 2 });

    expect(tableValidationService.assertTableValid).toHaveBeenCalledTimes(1);
    expect(
      mutationAuthorizationService.resolveDirectFieldPolicy,
    ).toHaveBeenCalledTimes(1);
    expect(mutationPreparationService.prepareCreateBody).toHaveBeenCalledTimes(
      2,
    );
    expect(queryBuilderService.insert).toHaveBeenNthCalledWith(
      1,
      'enfyra_route',
      { name: 'a', normalized: true },
      { batch: true },
    );
    expect(queryBuilderService.insert).toHaveBeenNthCalledWith(
      2,
      'enfyra_route',
      { name: 'b', normalized: true },
      { batch: true },
    );
  });
});
