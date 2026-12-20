import { describe, expect, it, vi } from 'vitest';
import knex from 'knex';
import { ObjectId } from 'mongodb';
import { QueryBuilderService } from '@enfyra/kernel';
import { UserRevocationService } from '../../src/domain/auth/services/user-revocation.service';
import {
  clearPreservedOAuthSession,
  setPreservedOAuthSession,
} from '../../src/domain/auth/utils/oauth-session-preservation.util';
import { TableRouteRouter } from '../../src/modules/dynamic-api/repositories/table-route.router';

describe('UserRevocationService session deletion scope', () => {
  it('publishes revocation when a full user form includes unchanged roles', async () => {
    const postUserRevocation = vi.fn(async () => undefined);
    const router = new TableRouteRouter({ postUserRevocation } as never);
    await router.getStrategy('enfyra_user').afterUpdateCommit!({
      tableName: 'enfyra_user',
      id: 'other-user',
      existing: { name: 'Before', roles: [{ id: 'role-1' }] },
      body: { name: 'After', roles: [{ id: 'role-1' }] },
    });
    expect(postUserRevocation).toHaveBeenCalledWith('other-user');
  });

  it.each(['pg', 'mysql2'])(
    'keeps other users sessions on %s',
    async (client) => {
      const statements: Array<{ sql: string; bindings: unknown[] }> = [];
      const sql = knex({ client });
      sql.client.acquireConnection = vi.fn(async () => ({}));
      sql.client.releaseConnection = vi.fn(async () => undefined);
      sql.client._query = vi.fn(async (_connection, query) => {
        statements.push({ sql: query.sql, bindings: query.bindings });
        query.response =
          client === 'pg'
            ? { command: 'DELETE', rowCount: 1 }
            : [{ affectedRows: 1 }, []];
        return query;
      });

      const queryBuilderService = new QueryBuilderService({
        knexService: { getKnex: () => sql },
        databaseConfigService: {
          getDbType: () => (client === 'pg' ? 'postgres' : 'mysql'),
        },
        lazyRef: {},
      });
      let handler: ((channel: string, message: string) => void) | undefined;
      const service = new UserRevocationService({
        queryBuilderService,
        cacheService: {} as never,
        redisPubSubService: {
          subscribeWithHandler: (
            _channel: string,
            callback: typeof handler,
          ) => {
            handler = callback;
          },
        } as never,
      });

      try {
        await service.init();
        handler!('user:revoked', JSON.stringify({ userId: 'other-user' }));
        await vi.waitFor(() => expect(statements).toHaveLength(1));
        expect(statements[0].sql.toLowerCase()).toContain('where');
        expect(statements[0].bindings).toContain('other-user');
      } finally {
        await sql.destroy();
      }
    },
  );

  it('deletes only the target users sessions on MongoDB', async () => {
    const target = new ObjectId();
    const admin = new ObjectId();
    const sessions = new Map([
      ['target-session', { _id: 'target-session', user: target }],
      ['admin-session', { _id: 'admin-session', user: admin }],
    ]);
    const find = vi.fn((filter: { user?: ObjectId | { $eq: ObjectId } }) => {
      const expected =
        filter.user && '$eq' in filter.user ? filter.user.$eq : filter.user;
      return {
        toArray: async () =>
          [...sessions.values()].filter((row) =>
            expected ? row.user.equals(expected) : true,
          ),
      };
    });
    const deleteOne = vi.fn(async (_table: string, id: string) =>
      sessions.delete(id),
    );
    const queryBuilderService = new QueryBuilderService({
      mongoService: { collection: () => ({ find }), deleteOne },
      databaseConfigService: { getDbType: () => 'mongodb' },
      lazyRef: {},
    });
    let handler: ((channel: string, message: string) => void) | undefined;
    const service = new UserRevocationService({
      queryBuilderService,
      cacheService: {} as never,
      redisPubSubService: {
        subscribeWithHandler: (_channel: string, callback: typeof handler) => {
          handler = callback;
        },
      } as never,
    });
    await service.init();
    handler!('user:revoked', JSON.stringify({ userId: target.toHexString() }));
    await vi.waitFor(() => expect(deleteOne).toHaveBeenCalledTimes(1));
    expect(find).toHaveBeenCalledWith(
      { user: { $eq: target } },
      { projection: { _id: 1 } },
    );
    expect([...sessions.keys()]).toEqual(['admin-session']);
  });

  it.each(['postgres', 'mysql', 'mongodb'])(
    'rejects object delete predicates before database IO on %s',
    async (dbType) => {
      const write = vi.fn(async () => 1);
      const getKnex = vi.fn(() => () => ({ delete: write }));
      const collection = vi.fn();
      const queryBuilder = new QueryBuilderService({
        knexService: { getKnex },
        mongoService: { collection },
        databaseConfigService: { getDbType: () => dbType },
        lazyRef: {},
      });
      const where = { userId: 'other-user' };
      await expect(
        queryBuilder.delete('enfyra_session', { where }),
      ).rejects.toThrow('Delete conditions must be an array');
      await expect(
        queryBuilder.deleteWithOptions({
          table: 'enfyra_session',
          where: where as never,
        }),
      ).rejects.toThrow('Delete conditions must be an array');
      expect(getKnex).not.toHaveBeenCalled();
      expect(collection).not.toHaveBeenCalled();
      expect(write).not.toHaveBeenCalled();
    },
  );

  it('publishes excludeSessionId only when a non-empty session id is provided', async () => {
    const publish = vi.fn(async () => undefined);
    const service = new UserRevocationService({
      queryBuilderService: { isMongoDb: () => false } as never,
      cacheService: {
        set: vi.fn(async () => undefined),
      } as never,
      redisPubSubService: { publish } as never,
    });

    await service.publish('user-1', { excludeSessionId: 'session-new' });
    await service.publish('user-1', { excludeSessionId: '   ' });
    await service.publish('user-1');

    expect(publish).toHaveBeenNthCalledWith(1, 'user:revoked', {
      userId: 'user-1',
      excludeSessionId: 'session-new',
    });
    expect(publish).toHaveBeenNthCalledWith(2, 'user:revoked', {
      userId: 'user-1',
    });
    expect(publish).toHaveBeenNthCalledWith(3, 'user:revoked', {
      userId: 'user-1',
    });
  });

  it.each(['pg', 'mysql2'])(
    'preserves only excludeSessionId on %s and fails closed on invalid values',
    async (client) => {
      const statements: Array<{ sql: string; bindings: unknown[] }> = [];
      const sql = knex({ client });
      sql.client.acquireConnection = vi.fn(async () => ({}));
      sql.client.releaseConnection = vi.fn(async () => undefined);
      sql.client._query = vi.fn(async (_connection, query) => {
        statements.push({ sql: query.sql, bindings: query.bindings });
        query.response =
          client === 'pg'
            ? { command: 'DELETE', rowCount: 1 }
            : [{ affectedRows: 1 }, []];
        return query;
      });

      const queryBuilderService = new QueryBuilderService({
        knexService: { getKnex: () => sql },
        databaseConfigService: {
          getDbType: () => (client === 'pg' ? 'postgres' : 'mysql'),
        },
        lazyRef: {},
      });
      let handler: ((channel: string, message: string) => void) | undefined;
      const service = new UserRevocationService({
        queryBuilderService,
        cacheService: {} as never,
        redisPubSubService: {
          subscribeWithHandler: (
            _channel: string,
            callback: typeof handler,
          ) => {
            handler = callback;
          },
        } as never,
      });

      try {
        await service.init();
        handler!(
          'user:revoked',
          JSON.stringify({
            userId: 'target-user',
            excludeSessionId: 'session-keep',
          }),
        );
        await vi.waitFor(() => expect(statements).toHaveLength(1));
        expect(statements[0].sql.toLowerCase()).toContain('!=');
        expect(statements[0].bindings).toEqual(['target-user', 'session-keep']);

        handler!(
          'user:revoked',
          JSON.stringify({
            userId: 'target-user',
            excludeSessionId: '   ',
          }),
        );
        await vi.waitFor(() => expect(statements).toHaveLength(2));
        expect(statements[1].sql.toLowerCase()).not.toContain('!=');
        expect(statements[1].bindings).toEqual(['target-user']);
      } finally {
        await sql.destroy();
      }
    },
  );

  it('preserves only excludeSessionId on MongoDB while deleting older sessions of the same user', async () => {
    const target = new ObjectId();
    const admin = new ObjectId();
    const keepSessionId = new ObjectId();
    const staleSessionId = new ObjectId();
    const adminSessionId = new ObjectId();
    const sessions = new Map<string, { _id: ObjectId; user: ObjectId }>([
      [keepSessionId.toHexString(), { _id: keepSessionId, user: target }],
      [staleSessionId.toHexString(), { _id: staleSessionId, user: target }],
      [adminSessionId.toHexString(), { _id: adminSessionId, user: admin }],
    ]);
    const find = vi.fn(
      (filter: {
        user?: ObjectId | { $eq: ObjectId };
        _id?: { $ne?: ObjectId | null };
        $and?: Array<{ _id?: { $ne?: ObjectId | null } }>;
      }) => {
        const expectedUser =
          filter.user && '$eq' in filter.user ? filter.user.$eq : filter.user;
        const excludedIds = [
          ...(filter._id && '$ne' in filter._id ? [filter._id.$ne] : []),
          ...(filter.$and ?? []).flatMap((clause) =>
            clause._id && '$ne' in clause._id ? [clause._id.$ne] : [],
          ),
        ];
        return {
          toArray: async () =>
            [...sessions.values()].filter((row) => {
              const userMatches = expectedUser
                ? row.user.equals(expectedUser)
                : true;
              const notExcluded = excludedIds.every((excludedId) => {
                if (excludedId === null) return row._id !== null;
                if (excludedId instanceof ObjectId) {
                  return !row._id.equals(excludedId);
                }
                return row._id !== excludedId;
              });
              return userMatches && notExcluded;
            }),
        };
      },
    );
    const deleteOne = vi.fn(async (_table: string, id: ObjectId | string) =>
      sessions.delete(typeof id === 'string' ? id : id.toHexString()),
    );
    const queryBuilderService = new QueryBuilderService({
      mongoService: { collection: () => ({ find }), deleteOne },
      databaseConfigService: { getDbType: () => 'mongodb' },
      lazyRef: {},
    });
    let handler: ((channel: string, message: string) => void) | undefined;
    const service = new UserRevocationService({
      queryBuilderService,
      cacheService: {} as never,
      redisPubSubService: {
        subscribeWithHandler: (_channel: string, callback: typeof handler) => {
          handler = callback;
        },
      } as never,
    });

    await service.init();
    handler!(
      'user:revoked',
      JSON.stringify({
        userId: target.toHexString(),
        excludeSessionId: keepSessionId.toHexString(),
      }),
    );
    await vi.waitFor(() => expect(deleteOne).toHaveBeenCalledTimes(1));
    expect(find).toHaveBeenCalledWith(
      {
        user: { $eq: target },
        $and: [{ _id: { $ne: null } }, { _id: { $ne: keepSessionId } }],
      },
      { projection: { _id: 1 } },
    );
    expect([...sessions.keys()]).toEqual([
      keepSessionId.toHexString(),
      adminSessionId.toHexString(),
    ]);
  });

  it('scopes preserved OAuth session exclusion strictly to updates of the same user', async () => {
    const postUserRevocation = vi.fn(async () => undefined);
    const router = new TableRouteRouter({ postUserRevocation } as never);
    const strategy = router.getStrategy('enfyra_user');
    const dynamicContext = {} as any;

    setPreservedOAuthSession(dynamicContext, {
      userId: 'target-user',
      sessionId: 'oauth-session-1',
    });

    await strategy.afterUpdateCommit!({
      tableName: 'enfyra_user',
      id: 'target-user',
      existing: { roles: [] },
      body: { roles: [{ id: 2 }] },
      dynamicContext,
    });
    await strategy.afterUpdateCommit!({
      tableName: 'enfyra_user',
      id: 'other-user',
      existing: { roles: [] },
      body: { roles: [{ id: 2 }] },
      dynamicContext,
    });
    await strategy.afterDeleteCommit!({
      tableName: 'enfyra_user',
      id: 'target-user',
      existing: { roles: [] },
      body: {},
      dynamicContext,
    });

    clearPreservedOAuthSession(dynamicContext);

    await strategy.afterUpdateCommit!({
      tableName: 'enfyra_user',
      id: 'target-user',
      existing: { roles: [] },
      body: { roles: [{ id: 3 }] },
      dynamicContext,
    });

    expect(postUserRevocation).toHaveBeenNthCalledWith(1, 'target-user', {
      excludeSessionId: 'oauth-session-1',
    });
    expect(postUserRevocation).toHaveBeenNthCalledWith(2, 'other-user');
    expect(postUserRevocation).toHaveBeenNthCalledWith(3, 'target-user');
    expect(postUserRevocation).toHaveBeenNthCalledWith(4, 'target-user');
  });
});
