import { describe, expect, it, vi } from 'vitest';
import { TableRouteRouter } from '../../src/modules/dynamic-api/repositories/table-route.router';

function createHandlers(overrides: Record<string, unknown> = {}): any {
  return {
    isSchemaRoutedTable: vi.fn(() => false),
    isTableDefinition: vi.fn(() => false),
    normalizeRouteMethods: vi.fn(),
    normalizeRouteMethodPatch: vi.fn(),
    syncRouteMethodConfigFlags: vi.fn(),
    normalizeExtension: vi.fn(),
    assertColumnRuleUnique: vi.fn(),
    assertGuardCreate: vi.fn(),
    assertGuardUpdate: vi.fn(),
    assertGuardRuleCreate: vi.fn(),
    assertGuardRuleUpdate: vi.fn(),
    assertFlowTriggerBody: vi.fn(),
    normalizeUserPassword: vi.fn(),
    normalizeFolderSlug: vi.fn(),
    postStorageDefault: vi.fn(),
    postFlowJobs: vi.fn(),
    postUserRevocation: vi.fn(),
    createRouteMethodConfigsForRoute: vi.fn(),
    createRouteMethodConfigsForMethod: vi.fn(),
    removeIncompleteRouteMethodMatrix: vi.fn(),
    ...overrides,
  };
}

describe('TableRouteRouter route method config lifecycle', () => {
  it.each([
    ['enfyra_route', 'createRouteMethodConfigsForRoute'],
    ['enfyra_method', 'createRouteMethodConfigsForMethod'],
  ] as const)(
    'marks %s creation as critical and removes incomplete matrices',
    async (tableName, createMethod) => {
      const failure = new Error('matrix failed');
      const removeIncompleteRouteMethodMatrix = vi.fn(async () => undefined);
      const handlers = createHandlers({
        [createMethod]: vi.fn(async () => {
          throw failure;
        }),
        removeIncompleteRouteMethodMatrix,
      });
      const strategy = new TableRouteRouter(handlers).getStrategy(tableName);

      expect(strategy.requiresCriticalReload).toBe(true);
      await expect(
        strategy.afterCreateWrite?.({
          tableName,
          id: 42,
          body: { isSystem: true },
          existing: null,
        }),
      ).rejects.toBe(failure);
      expect(removeIncompleteRouteMethodMatrix).toHaveBeenCalledWith(
        tableName,
        42,
      );
    },
  );
});

describe('TableRouteRouter enfyra_extension lifecycle', () => {
  it('forwards persisted extensionId when normalizing extension updates', async () => {
    const normalizeExtension = vi.fn(async () => undefined);
    const strategy = new TableRouteRouter(
      createHandlers({ normalizeExtension }),
    ).getStrategy('enfyra_extension');
    const body = { code: '<template><div /></template>' };

    await strategy.normalizeUpdate?.(
      body,
      { id: 46, extensionId: 'extension_persisted-id' },
      46,
    );
    expect(normalizeExtension).toHaveBeenNthCalledWith(
      1,
      body,
      'PATCH',
      'extension_persisted-id',
    );

    await strategy.normalizeUpdate?.(body, { id: 46, extensionId: null }, 46);
    expect(normalizeExtension).toHaveBeenNthCalledWith(2, body, 'PATCH', null);
  });
});
