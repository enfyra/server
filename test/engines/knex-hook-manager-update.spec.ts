import { AsyncLocalStorage } from 'async_hooks';
import { describe, expect, it, vi } from 'vitest';
import { runWithIoAbortSignal } from '@enfyra/kernel';
import { KnexHookManagerService } from '../../src/engines/knex/services/knex-hook-manager.service';

function createService() {
  const tableMetadata = {
    name: 'ai_models',
    columns: [
      {
        name: 'id',
        type: 'int',
        isPrimary: true,
        isPublished: true,
        isUpdatable: false,
      },
      {
        name: 'upstreamModel',
        type: 'varchar',
        isNullable: true,
        isPublished: false,
        isUpdatable: true,
      },
    ],
    relations: [],
  };
  const metadata = {
    tables: new Map([['ai_models', tableMetadata]]),
  };
  const runtimeRegistryService = {
    getMetadata: vi.fn(() => metadata),
    getTableMetadata: vi.fn(() => tableMetadata),
  };
  const service = new KnexHookManagerService({
    runtimeRegistryService: runtimeRegistryService as any,
  });
  const knexContext = new AsyncLocalStorage<any>();
  const cascadeContext = new AsyncLocalStorage<Map<string, any>>();
  const policyContext = new AsyncLocalStorage<any>();
  const fieldPermissionContext = new AsyncLocalStorage<any>();
  const knex = { raw: vi.fn() } as any;

  service.initialize(
    'postgres',
    knex,
    knexContext,
    cascadeContext,
    policyContext,
    fieldPermissionContext,
    () => knex,
    (_tableName, data) => data,
    (_tableName, data) => data,
    vi.fn(),
    vi.fn(),
  );
  return service;
}

describe('KnexHookManagerService update normalization', () => {
  it('preserves an authorized null update for an unpublished nullable field', async () => {
    const service = createService();

    const result = await service.runHooks('beforeUpdate', 'ai_models', {
      id: 7,
      upstreamModel: null,
    });

    expect(result).toHaveProperty('upstreamModel', null);
  });

  it('blocks overwriting an isUpdatable=false FK via relation object/array or nested create', async () => {
    const updateCalls: Array<{ table: string; payload: any }> = [];
    const insertWithCascade = vi.fn(async () => ({ id: 99 }));
    const postMeta = {
      name: 'post',
      columns: [
        { name: 'id', type: 'int', isPrimary: true, isUpdatable: false },
        { name: 'title', type: 'varchar', isUpdatable: true },
        { name: 'authorId', type: 'int', isUpdatable: false },
      ],
      relations: [
        {
          propertyName: 'author',
          type: 'many-to-one',
          targetTableName: 'enfyra_user',
          foreignKeyColumn: 'authorId',
        },
      ],
    };
    const updatablePostMeta = {
      name: 'post_updatable',
      columns: [
        { name: 'id', type: 'int', isPrimary: true, isUpdatable: false },
        { name: 'authorId', type: 'int', isUpdatable: true },
      ],
      relations: [
        {
          propertyName: 'author',
          type: 'many-to-one',
          targetTableName: 'enfyra_user',
          foreignKeyColumn: 'authorId',
        },
      ],
    };
    const metadata = {
      tables: new Map([
        ['post', postMeta],
        ['post_updatable', updatablePostMeta],
      ]),
    };
    const runtimeRegistryService = {
      getMetadata: () => metadata,
      getTableMetadata: (name: string) => metadata.tables.get(name),
    };
    const service = new KnexHookManagerService({
      runtimeRegistryService: runtimeRegistryService as any,
    });
    const knexContext = new AsyncLocalStorage<any>();
    const cascadeContext = new AsyncLocalStorage<Map<string, any>>();
    const policyContext = new AsyncLocalStorage<any>();
    const fieldPermissionContext = new AsyncLocalStorage<any>();
    const knex: any = vi.fn((table: string) => ({
      where: vi.fn().mockReturnThis(),
      update: vi.fn(async (payload: any) => {
        updateCalls.push({ table, payload });
        return 1;
      }),
    }));
    knex.raw = vi.fn();
    knex.client = { config: { client: 'postgres' } };
    knex.transaction = vi.fn(async (cb: (trx: any) => Promise<any>) => {
      const trx: any = Object.assign(vi.fn(knex), {
        isCompleted: () => true,
        rollback: vi.fn(async () => {}),
      });
      return cb(trx);
    });

    service.initialize(
      'postgres',
      knex,
      knexContext,
      cascadeContext,
      policyContext,
      fieldPermissionContext,
      () => knex,
      (_t, d) => d,
      (_t, d) => d,
      insertWithCascade,
      vi.fn(),
    );

    const cascadeMap1 = new Map<string, any>();
    await cascadeContext.run(cascadeMap1, async () => {
      const processed = await service.runHooks('beforeUpdate', 'post', {
        id: 7,
        title: 'Safe',
        author: { id: 999 },
      });
      expect(processed).not.toHaveProperty('authorId');
      await service.runHooks('afterUpdate', 'post', 7);
    });
    expect(updateCalls).toHaveLength(0);

    const cascadeMap2 = new Map<string, any>();
    await cascadeContext.run(cascadeMap2, async () => {
      const processed = await service.runHooks('beforeUpdate', 'post', {
        id: 7,
        author: [{ id: 999 }],
      });
      expect(processed).not.toHaveProperty('authorId');
      await service.runHooks('afterUpdate', 'post', 7);
    });
    expect(updateCalls).toHaveLength(0);

    const cascadeMap3 = new Map<string, any>();
    await cascadeContext.run(cascadeMap3, async () => {
      await service.runHooks('beforeUpdate', 'post', {
        id: 7,
        author: { name: 'New Author' },
      });
      await service.runHooks('afterUpdate', 'post', 7);
    });
    expect(insertWithCascade).not.toHaveBeenCalled();
    expect(updateCalls).toHaveLength(0);

    const cascadeMap4 = new Map<string, any>();
    await cascadeContext.run(cascadeMap4, async () => {
      const processed = await service.runHooks(
        'beforeUpdate',
        'post_updatable',
        {
          id: 7,
          author: [{ id: 42 }],
        },
      );
      expect(processed).toHaveProperty('authorId', 42);
      await service.runHooks('afterUpdate', 'post_updatable', 7);
    });
    expect(updateCalls).toHaveLength(0);

    const controller = new AbortController();
    const removeSpy = vi.spyOn(controller.signal, 'removeEventListener');
    const qb: any = {
      _single: { table: 'post_updatable' },
      insert: vi.fn(async () => [1]),
      update: vi.fn(async () => 1),
      delete: vi.fn(async () => 1),
      then: vi.fn(),
    };
    const wrapped = service.wrapQueryBuilder(
      qb,
      knex,
      () => knex,
      knexContext,
      cascadeContext,
    );
    await runWithIoAbortSignal(controller.signal, () =>
      wrapped.update({ title: 'ok' }),
    );
    expect(removeSpy).toHaveBeenCalledTimes(1);
  });
});
