import { ObjectId } from 'mongodb';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { DatabaseConfigService } from '../../src/shared/services';
import { PolicyService } from '../../src/domain/policy';
import {
  clearLocalUserCacheForTesting,
  loadCachedUserWithRoles,
  loadUserWithRoles,
  primeCachedUserSnapshot,
} from '../../src/shared/utils/load-user-with-role.util';

function makeAuthorizationCache(revision = 'test') {
  const values = new Map<string, unknown>();
  return {
    get: vi.fn(async (key: string) => values.get(key) ?? revision),
    set: vi.fn(async (key: string, value: unknown) => {
      values.set(key, value);
    }),
    setRevision(value: string) {
      revision = value;
    },
  } as any;
}

describe('loadUserWithRoles', () => {
  afterEach(() => {
    DatabaseConfigService.resetForTesting();
    clearLocalUserCacheForTesting();
  });

  it('returns null for invalid Mongo user ids without querying', async () => {
    DatabaseConfigService.overrideForTesting('mongodb');
    const queryBuilder = {
      isMongoDb: () => true,
      findOne: vi.fn(),
    } as any;

    await expect(loadUserWithRoles(queryBuilder, 'admin')).resolves.toBeNull();

    expect(queryBuilder.findOne).not.toHaveBeenCalled();
  });

  it('queries Mongo users and every assigned role with ObjectId values', async () => {
    DatabaseConfigService.overrideForTesting('mongodb');
    const userId = new ObjectId();
    const roleId = new ObjectId();
    const moderatorRoleId = new ObjectId();
    const role = { _id: roleId, name: 'Member' };
    const moderatorRole = { _id: moderatorRoleId, name: 'Moderator' };
    const user = {
      _id: userId,
      email: 'root@example.com',
      roles: [roleId, moderatorRoleId],
    };
    const findOne = vi.fn(async ({ table, where }) => {
      if (table === 'enfyra_user') return user;
      if (table === 'enfyra_role') {
        return roleId.equals(where?._id) ? role : moderatorRole;
      }
      return null;
    });
    const queryBuilder = {
      isMongoDb: () => true,
      findOne,
    } as any;

    const result = await loadUserWithRoles(queryBuilder, userId.toHexString());

    expect(findOne).toHaveBeenNthCalledWith(1, {
      table: 'enfyra_user',
      where: { _id: userId },
      fields: ['*', 'roles.*'],
      deep: { roles: { limit: -1 } },
    });
    expect(findOne).toHaveBeenNthCalledWith(2, {
      table: 'enfyra_role',
      where: { _id: roleId },
    });
    expect(findOne).toHaveBeenNthCalledWith(3, {
      table: 'enfyra_role',
      where: { _id: moderatorRoleId },
    });
    expect(result?.roles).toEqual([role, moderatorRole]);
  });

  it('returns null for invalid SQL uuid-like ids without querying', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const queryBuilder = {
      isMongoDb: () => false,
      findOne: vi.fn(),
    } as any;

    await expect(
      loadUserWithRoles(queryBuilder, '69f21541e94cdbc8666b1a52'),
    ).resolves.toBeNull();

    expect(queryBuilder.findOne).not.toHaveBeenCalled();
  });

  it('returns null for SQL ObjectId values without querying', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const queryBuilder = {
      isMongoDb: () => false,
      findOne: vi.fn(),
    } as any;

    await expect(
      loadUserWithRoles(queryBuilder, new ObjectId()),
    ).resolves.toBeNull();

    expect(queryBuilder.findOne).not.toHaveBeenCalled();
  });

  it('queries SQL users with UUID ids and integer role ids', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const userId = '6dcaf98d-07a0-4d7e-88ad-87dd1e3b113d';
    const role = { id: 1, name: 'Admin' };
    const user = { id: userId, email: 'root@example.com', roles: [{ id: 1 }] };
    const findOne = vi.fn(async ({ table }) => {
      if (table === 'enfyra_user') return user;
      if (table === 'enfyra_role') return role;
      return null;
    });
    const queryBuilder = {
      isMongoDb: () => false,
      findOne,
    } as any;

    const result = await loadUserWithRoles(queryBuilder, userId);

    expect(findOne).toHaveBeenNthCalledWith(1, {
      table: 'enfyra_user',
      where: { id: userId },
      fields: ['*', 'roles.*'],
      deep: { roles: { limit: -1 } },
    });
    expect(findOne).toHaveBeenNthCalledWith(2, {
      table: 'enfyra_role',
      where: { id: 1 },
    });
    expect(result?.roles).toEqual([role]);
  });

  it('hydrates full SQL roles from wildcard relation stubs', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const user = {
      id: '6dcaf98d-07a0-4d7e-88ad-87dd1e3b113d',
      email: 'member@example.com',
      roles: [{ id: 2 }],
    };
    const role = { id: 2, name: 'Member' };
    const findOne = vi.fn(async ({ table }) => {
      if (table === 'enfyra_user') return user;
      if (table === 'enfyra_role') return role;
      return null;
    });
    const queryBuilder = {
      isMongoDb: () => false,
      findOne,
    } as any;

    const result = await loadUserWithRoles(queryBuilder, user.id);

    expect(findOne).toHaveBeenNthCalledWith(2, {
      table: 'enfyra_role',
      where: { id: 2 },
    });
    expect(result?.roles).toEqual([role]);
  });

  it.each(['postgres', 'mongodb'] as const)(
    'refreshes every assigned role in the %s user cache',
    async (backend) => {
      DatabaseConfigService.overrideForTesting(backend);
      const mongo = backend === 'mongodb';
      const idField = mongo ? '_id' : 'id';
      const id = mongo
        ? new ObjectId()
        : '6dcaf98d-07a0-4d7e-88ad-87dd1e3b113d';
      let roles = Array.from({ length: 12 }, (_, index) => ({
        [idField]: mongo ? new ObjectId() : index + 1,
        name: `role-${index}`,
      }));
      const lastRole = roles[11];
      const findOne = vi.fn(async ({ table, where, deep }: any) => {
        if (table === 'enfyra_user')
          return {
            [idField]: id,
            roles: deep?.roles?.limit === -1 ? [...roles] : roles.slice(0, 10),
          };
        return (
          roles.find(
            (role) => String(role[idField]) === String(where[idField]),
          ) ?? null
        );
      });
      const qb = { isMongoDb: () => mongo, findOne } as any;
      const cache = makeAuthorizationCache('initial');
      const policy = new PolicyService({} as any);
      const routeData = {
        routePermissions: [{ isEnabled: true, role: lastRole }],
      };
      const loaded = await loadCachedUserWithRoles(qb, cache, id);
      expect(loaded.roles).toHaveLength(12);
      expect(
        policy.checkRequestAccess({ method: 'GET', user: loaded, routeData })
          .allow,
      ).toBe(true);
      expect(
        policy.checkRequestAccess({
          method: 'GET',
          user: { id: 'outsider', roles: [] },
          routeData,
        }).allow,
      ).toBe(false);
      roles = roles.slice(0, 11);
      cache.setRevision('after-role-removal');
      const refreshed = await loadCachedUserWithRoles(qb, cache, id);
      expect(refreshed.roles).toHaveLength(11);
      expect(
        policy.checkRequestAccess({ method: 'GET', user: refreshed, routeData })
          .allow,
      ).toBe(false);
    },
  );

  it('returns local cached users without querying the database', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const cachedUser = { id: '1', email: 'cached@example.com' };
    primeCachedUserSnapshot('1', cachedUser);
    const cacheService = makeAuthorizationCache();
    const queryBuilder = {
      isMongoDb: () => false,
      findOne: vi.fn(),
    } as any;

    await expect(
      loadCachedUserWithRoles(queryBuilder, cacheService, '1'),
    ).resolves.toBe(cachedUser);

    expect(queryBuilder.findOne).not.toHaveBeenCalled();
  });

  it('caches loaded users in the local process for one minute', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const user = { id: '1', email: 'root@example.com', roles: [{ id: 2 }] };
    const role = { id: 2, name: 'Admin' };
    const findOne = vi.fn(async ({ table }) => {
      if (table === 'enfyra_user') return user;
      if (table === 'enfyra_role') return role;
      return null;
    });
    const queryBuilder = {
      isMongoDb: () => false,
      findOne,
    } as any;
    const cacheService = makeAuthorizationCache();

    const result = await loadCachedUserWithRoles(
      queryBuilder,
      cacheService,
      '1',
    );
    const cachedResult = await loadCachedUserWithRoles(
      queryBuilder,
      cacheService,
      '1',
    );

    expect(result?.roles).toEqual([role]);
    expect(cachedResult).toBe(result);
    expect(findOne).toHaveBeenCalledTimes(2);
  });

  it('rehydrates when the shared authorization revision changes without local invalidation', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const user = { id: '1', email: 'member@example.com', roles: [{ id: 2 }] };
    const role = { id: 2, name: 'Member' };
    const findOne = vi.fn(async ({ table }) => {
      if (table === 'enfyra_user') return { ...user, roles: [...user.roles] };
      if (table === 'enfyra_role') return role;
      return null;
    });
    const queryBuilder = {
      isMongoDb: () => false,
      findOne,
    } as any;
    const cacheService = makeAuthorizationCache('before');

    await loadCachedUserWithRoles(queryBuilder, cacheService, '1');
    cacheService.setRevision('after');
    await loadCachedUserWithRoles(queryBuilder, cacheService, '1');

    expect(findOne).toHaveBeenCalledTimes(4);
  });

  it('batches multi-role hydration into one _in query and deduplicates Mongo ObjectIds', async () => {
    DatabaseConfigService.overrideForTesting('mongodb');
    const userId = new ObjectId();
    const roleA = new ObjectId();
    const roleB = new ObjectId();
    const duplicateRoleA = new ObjectId(roleA.toHexString());
    const findOne = vi.fn(async () => ({
      _id: userId,
      roles: [roleA, duplicateRoleA, roleB],
    }));
    const find = vi.fn(async () => ({
      data: [
        { _id: roleA, name: 'Admin' },
        { _id: roleB, name: 'Editor' },
      ],
    }));
    const queryBuilder = {
      isMongoDb: () => true,
      findOne,
      find,
    } as any;

    const loaded = await loadUserWithRoles(queryBuilder, userId.toHexString());

    expect(findOne).toHaveBeenCalledTimes(1);
    expect(find).toHaveBeenCalledTimes(1);
    expect(find).toHaveBeenCalledWith({
      table: 'enfyra_role',
      filter: { _id: { _in: [duplicateRoleA, roleB] } },
      limit: -1,
    });
    expect(loaded.roles).toHaveLength(2);
  });

  it('deduplicates concurrent loadCachedUserWithRoles cache misses in-flight', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const findOne = vi.fn(async ({ table }) => {
      await gate;
      if (table === 'enfyra_user') return { id: '1', roles: [{ id: 2 }] };
      return { id: 2, name: 'Member' };
    });
    const queryBuilder = { isMongoDb: () => false, findOne } as any;
    const cacheService = makeAuthorizationCache('rev-1');

    const p1 = loadCachedUserWithRoles(queryBuilder, cacheService, '1');
    const p2 = loadCachedUserWithRoles(queryBuilder, cacheService, '1');
    const p3 = loadCachedUserWithRoles(queryBuilder, cacheService, '1');
    release();

    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
    expect(r1).toBe(r2);
    expect(r2).toBe(r3);
    expect(findOne).toHaveBeenCalledTimes(2);
  });

  it('caps the local user cache at 10000 entries using LRU eviction', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const cacheService = makeAuthorizationCache('rev-lru');
    const findOne = vi.fn(async ({ where }) => ({ id: where.id, roles: [] }));
    const queryBuilder = { isMongoDb: () => false, findOne } as any;

    for (let i = 1; i <= 10_000; i++) {
      primeCachedUserSnapshot(String(i), { id: String(i), roles: [] }, 'rev-lru');
    }

    await loadCachedUserWithRoles(queryBuilder, cacheService, '1');
    expect(findOne).not.toHaveBeenCalled();

    primeCachedUserSnapshot('10001', { id: '10001', roles: [] }, 'rev-lru');

    await loadCachedUserWithRoles(queryBuilder, cacheService, '1');
    expect(findOne).not.toHaveBeenCalled();

    await loadCachedUserWithRoles(queryBuilder, cacheService, '2');
    expect(findOne).toHaveBeenCalledTimes(1);
  });
});
