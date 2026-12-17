import { ObjectId } from 'mongodb';
import { AsyncLocalStorage } from 'node:async_hooks';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { BaseCacheService } from '../../src/engines/cache/services/base-cache.service';
import { GuardAlertService } from '../../src/engines/cache/services/guard-alert.service';
import { GuardEvaluatorService } from '../../src/engines/cache/services/guard-evaluator.service';
import type { GuardNode } from '../../src/engines/cache/types/guard.types';
import { generateColumnDefinition } from '../../src/engines/knex/utils/migration/sql-generator';
import { MongoService } from '../../src/engines/mongo/services/mongo.service';
import { shutdown } from '../../src/init';
import { DynamicMutationAuthorizationService } from '../../src/modules/dynamic-api/services/dynamic-mutation-authorization.service';
import { DynamicReadAuthorizationService } from '../../src/modules/dynamic-api/services/dynamic-read-authorization.service';
import { TableManagementValidationService } from '../../src/modules/table-management/services/table-validation.service';
import { assertRuntimeNestedMetadataIdsOwned } from '../../src/modules/table-management/utils/runtime-schema-normalization.util';
import {
  decodeEncryptedFieldValue,
  encodeEncryptedFieldPlainValue,
} from '../../src/shared/utils/encrypted-field.util';
import { compileCidrPattern } from '../../src/shared/utils/ip-address.util';
import {
  clearLocalUserCacheForTesting,
  invalidateCachedUserWithRoles,
  loadCachedUserWithRoles,
} from '../../src/shared/utils/load-user-with-role.util';
import { coerceTemporalContractValue } from '../../src/shared/utils/temporal-write.util';

describe('Wave 2 regressions & security fixes', () => {
  afterEach(() => {
    clearLocalUserCacheForTesting();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('S4#1 + S4#3: strips denied fields on comma/array wildcards and owning FK columns in read auth', async () => {
    const tables = new Map<string, any>([
      [
        'posts',
        {
          name: 'posts',
          columns: [
            { name: 'id', isPrimary: true, isPublished: true },
            { name: 'title', isPublished: true },
            { name: 'secretNote', isPublished: true },
          ],
          relations: [
            {
              propertyName: 'author',
              type: 'many-to-one',
              targetTableName: 'users',
              isPublished: true,
            },
          ],
        },
      ],
      [
        'users',
        {
          name: 'users',
          columns: [{ name: 'name', isPublished: true }],
          relations: [],
        },
      ],
    ]);

    const deniedAuthorPolicy = [
      {
        unconditionalAllowedColumns: new Set<string>(),
        unconditionalAllowedRelations: new Set<string>(),
        unconditionalDeniedColumns: new Set<string>(['secretNote']),
        unconditionalDeniedRelations: new Set<string>(['author']),
        rules: [
          {
            id: 'deny-secret-note',
            isEnabled: true,
            action: 'read',
            effect: 'deny',
            tableName: 'posts',
            roleId: null,
            allowedUserIds: ['10'],
            columnName: 'secretNote',
            relationPropertyName: null,
            condition: null,
          },
          {
            id: 'deny-author',
            isEnabled: true,
            action: 'read',
            effect: 'deny',
            tableName: 'posts',
            roleId: null,
            allowedUserIds: ['10'],
            columnName: null,
            relationPropertyName: 'author',
            condition: null,
          },
        ],
      },
    ];

    const authService = new DynamicReadAuthorizationService({
      runtimeRegistryService: {
        requireMetadata: () => ({ tables }),
        lookupTableByName: (name: string) => tables.get(name),
        getFieldPermissionPoliciesFor: () => deniedAuthorPolicy,
      } as any,
    });

    const commaWildcard = await authService.stripDeniedFields({
      tableName: 'posts',
      fields: 'title, *',
      deep: undefined,
      context: { $user: { id: 10, role: { name: 'member' } } },
      enforceFieldPermission: true,
    });
    expect(commaWildcard.fields).toBe('id,title');

    const arrayCommaWildcard = await authService.stripDeniedFields({
      tableName: 'posts',
      fields: ['title, *'],
      deep: undefined,
      context: { $user: { id: 10, role: { name: 'member' } } },
      enforceFieldPermission: true,
    });
    expect(arrayCommaWildcard.fields).toBe('id,title');

    const strippedFk = await authService.stripDeniedFields({
      tableName: 'posts',
      fields: 'title, authorId',
      deep: undefined,
      context: { $user: { id: 10, role: { name: 'member' } } },
      enforceFieldPermission: true,
    });
    expect(strippedFk.fields).toBe('title');

    await expect(
      authService.assertQueryAllowed({
        tableName: 'posts',
        context: {
          $user: { id: 10, role: { name: 'member' } },
          $query: { filter: { authorId: { _eq: 1 } } },
        },
        enforceFieldPermission: true,
      }),
    ).rejects.toThrow(/filter/i);

    tables.set('posts_custom', {
      name: 'posts_custom',
      columns: [
        { name: 'id', isPrimary: true, isPublished: true },
        { name: 'title', isPublished: true },
      ],
      relations: [
        {
          propertyName: 'author',
          type: 'many-to-one',
          foreignKeyColumn: 'writer_ref',
          targetTableName: 'users',
          isPublished: true,
        },
      ],
    });
    const allowedAuthorAuth = new DynamicReadAuthorizationService({
      runtimeRegistryService: {
        requireMetadata: () => ({ tables }),
        lookupTableByName: (name: string) => tables.get(name),
        getFieldPermissionPoliciesFor: (_u: unknown, tableName: string) =>
          tableName === 'posts_custom'
            ? [
                {
                  unconditionalAllowedColumns: new Set<string>(),
                  unconditionalAllowedRelations: new Set<string>(),
                  unconditionalDeniedColumns: new Set<string>(),
                  unconditionalDeniedRelations: new Set<string>(['author']),
                  rules: [
                    {
                      id: 'deny-custom-author',
                      isEnabled: true,
                      action: 'read',
                      effect: 'deny',
                      tableName: 'posts_custom',
                      roleId: null,
                      allowedUserIds: ['10'],
                      columnName: null,
                      relationPropertyName: 'author',
                      condition: null,
                    },
                  ],
                },
              ]
            : [],
      } as any,
    });
    const customFkStripped = await allowedAuthorAuth.stripDeniedFields({
      tableName: 'posts_custom',
      fields: 'title, writer_ref',
      deep: undefined,
      context: { $user: { id: 10, role: { name: 'member' } } },
      enforceFieldPermission: true,
    });
    expect(customFkStripped.fields).toBe('title');
    await expect(
      allowedAuthorAuth.assertQueryAllowed({
        tableName: 'posts_custom',
        context: {
          $user: { id: 10, role: { name: 'member' } },
          $query: { filter: { writer_ref: { _eq: 1 } } },
        },
        enforceFieldPermission: true,
      }),
    ).rejects.toThrow(/filter/i);

    const openAuth = new DynamicReadAuthorizationService({
      runtimeRegistryService: {
        requireMetadata: () => ({ tables }),
        lookupTableByName: (name: string) => tables.get(name),
        getFieldPermissionPoliciesFor: () => [],
      } as any,
    });
    const preservedDotted = await openAuth.stripDeniedFields({
      tableName: 'posts',
      fields: '*, author.name',
      deep: undefined,
      context: { $user: { id: 10, role: { name: 'member' } } },
      enforceFieldPermission: true,
    });
    expect(preservedDotted.fields).toBe('id,title,secretNote,author,author.name');
  });

  it('S4#4: cascade update fetches persisted row with fields:* instead of evaluating caller payload', async () => {
    const metadata = {
      name: 'posts',
      columns: [
        { name: 'id', isPrimary: true, isPublished: true },
        { name: 'ownerId', isPublished: true },
        { name: 'status', isPublished: false },
      ],
      relations: [],
    };
    const findMock = vi.fn(async () => ({
      data: [{ id: 5, ownerId: 99, status: 'draft' }],
    }));
    const compiledPolicies = [
      {
        unconditionalAllowedColumns: new Set<string>(),
        unconditionalAllowedRelations: new Set<string>(),
        unconditionalDeniedColumns: new Set<string>(),
        unconditionalDeniedRelations: new Set<string>(),
        rules: [
          {
            id: 'allow-status-owner',
            isEnabled: true,
            action: 'update',
            effect: 'allow',
            tableName: 'posts',
            roleId: null,
            allowedUserIds: ['10'],
            columnName: 'status',
            relationPropertyName: null,
            condition: { ownerId: { _eq: '{{$user.id}}' } },
          },
        ],
      },
    ];
    const service = new DynamicMutationAuthorizationService({
      context: { $user: { id: 10, role: { name: 'member' } } } as any,
      enforceFieldPermission: true,
      policyService: {} as any,
      queryBuilderService: {
        getPkField: () => 'id',
        find: findMock,
      } as any,
      runtimeRegistryService: {
        lookupTableByName: () => metadata,
        getFieldPermissionPoliciesFor: () => compiledPolicies,
      } as any,
      tableName: 'posts',
    });

    const data: Record<string, unknown> = {
      id: 5,
      ownerId: 10,
      status: 'published',
    };
    await (service as any).stripUnauthorizedCascadeFields(
      'posts',
      'update',
      data,
    );
    expect(findMock).toHaveBeenCalledTimes(1);
    expect(findMock).toHaveBeenCalledWith(
      expect.objectContaining({
        table: 'posts',
        fields: '*',
        limit: 1,
      }),
    );
    expect(data.status).toBeUndefined();
  });

  it('S4#5: skipped user-scoped rule and empty enabled child do not short-circuit OR guard to allow', async () => {
    const evaluator = new GuardEvaluatorService({
      rateLimitService: {
        check: vi.fn(),
      } as any,
    });
    const baseGuard = (): GuardNode => ({
      id: 1,
      name: 'or-guard',
      position: 'post_auth',
      combinator: 'or',
      priority: 1,
      isEnabled: true,
      isGlobal: false,
      type: 'route',
      gqlOperation: null,
      tableName: null,
      parentId: null,
      routeId: 1,
      routePath: '/test',
      excludeRouteIds: new Set(),
      excludeRoutePaths: new Set(),
      methodIds: [],
      methods: [],
      children: [],
      rules: [],
    });

    const userScopedGuard = baseGuard();
    userScopedGuard.rules = [
      {
        id: 1,
        type: 'ip_whitelist',
        config: { ips: ['10.0.0.0/8'] },
        priority: 1,
        isEnabled: true,
        userIds: ['special-user'],
      },
      {
        id: 2,
        type: 'ip_whitelist',
        config: { ips: ['192.168.1.0/24'] },
        priority: 2,
        isEnabled: true,
        userIds: [],
      },
    ];
    const res1 = await evaluator.evaluateGuard(userScopedGuard, {
      clientIp: '203.0.113.9',
      routePath: '/test',
      method: 'GET',
      userId: 'normal-user',
    });
    expect(res1.reject?.errorCode).toBe('IP_NOT_ALLOWED');

    const emptyChildGuard = baseGuard();
    emptyChildGuard.children = [baseGuard()];
    emptyChildGuard.rules = [
      {
        id: 3,
        type: 'ip_blacklist',
        config: { ips: ['203.0.113.9'] },
        priority: 1,
        isEnabled: true,
        userIds: [],
      },
    ];
    const res2 = await evaluator.evaluateGuard(emptyChildGuard, {
      clientIp: '203.0.113.9',
      routePath: '/test',
      method: 'GET',
      userId: 'normal-user',
    });
    expect(res2.reject?.errorCode).toBe('IP_BLOCKED');
  });

  it('S4#7 + S4#9: rejects invalid IPv4-mapped IPv6 CIDR prefixes and forged short IV or GCM tag', () => {
    expect(compileCidrPattern('::ffff:10.0.0.0/64')).toBeNull();
    expect(compileCidrPattern('::ffff:10.0.0.0/129')).toBeNull();
    expect(compileCidrPattern('::ffff:10.0.0.0/8')).not.toBeNull();
    expect(compileCidrPattern('::ffff:10.0.0.0/104')).not.toBeNull();

    const oldKey = process.env.SECRET_KEY;
    process.env.SECRET_KEY = 'test-secret-key-wave2';
    try {
      const encoded = encodeEncryptedFieldPlainValue('secret');
      const parts = encoded.split(':');
      expect(parts).toHaveLength(5);
      expect(decodeEncryptedFieldValue(encoded)).toBe('secret');

      const shortIv = `${parts[0]}:${parts[1]}:${Buffer.from([1, 2, 3]).toString('base64')}:${parts[3]}:${parts[4]}`;
      expect(() => decodeEncryptedFieldValue(shortIv)).toThrow();

      const shortTag = `${parts[0]}:${parts[1]}:${parts[2]}:${Buffer.from([1, 2, 3, 4]).toString('base64')}:${parts[4]}`;
      expect(() => decodeEncryptedFieldValue(shortTag)).toThrow();
    } finally {
      if (oldKey === undefined) delete process.env.SECRET_KEY;
      else process.env.SECRET_KEY = oldKey;
    }
  });

  it('S4#10: invalidated in-flight user load does not poison localUserCache', async () => {
    let resolveFirstUser!: (val: any) => void;
    let loadCount = 0;
    const queryBuilder = {
      isMongoDb: () => false,
      findOne: vi.fn(async ({ table }: { table: string }) => {
        if (table === 'enfyra_user') {
          loadCount++;
          if (loadCount === 1) {
            return new Promise((resolve) => {
              resolveFirstUser = resolve;
            });
          }
          return { id: 7, roles: [], role: { id: 2, name: 'fresh' } };
        }
        return null;
      }),
    } as any;
    const cache = {
      get: vi.fn(async () => 'rev-1'),
      set: vi.fn(async () => undefined),
    } as any;

    const first = loadCachedUserWithRoles(queryBuilder, cache, 7);
    await Promise.resolve();
    await Promise.resolve();
    invalidateCachedUserWithRoles(7);
    resolveFirstUser({ id: 7, roles: [], role: { id: 1, name: 'stale' } });
    await first;

    const second = await loadCachedUserWithRoles(queryBuilder, cache, 7);
    expect(second?.role?.name).toBe('fresh');
    expect(loadCount).toBe(2);
  });

  it('S1#1 + S1#2: validates varchar/decimal DDL options, escapes MySQL enum backslash, and checks column/relation ownership', () => {
    expect(() =>
      generateColumnDefinition(
        { name: 'code', type: 'varchar', options: { length: '255) NOT NULL;--' } },
        'mysql',
      ),
    ).toThrow();
    expect(() =>
      generateColumnDefinition(
        { name: 'code', type: 'varchar', options: { length: true } },
        'mysql',
      ),
    ).toThrow();
    expect(
      generateColumnDefinition(
        { name: 'amount', type: 'decimal', options: { precision: 100, scale: 50 } },
        'postgres',
      ),
    ).toBe('DECIMAL(100, 50)');
    expect(() =>
      generateColumnDefinition(
        { name: 'amount', type: 'decimal', options: { precision: 100, scale: 50 } },
        'mysql',
      ),
    ).toThrow();
    expect(
      generateColumnDefinition(
        { name: 'amount', type: 'decimal', options: { precision: 12, scale: 0 } },
        'mysql',
      ),
    ).toBe('DECIMAL(12, 0)');
    expect(
      generateColumnDefinition(
        { name: 'kind', type: 'enum', options: ['a\\b', "c'd"] },
        'mysql',
      ),
    ).toBe("ENUM('a\\\\b', 'c''d')");

    const validator = new TableManagementValidationService();
    try {
      validator.validateColumns(
        [{ name: 'bad', type: 'varchar', options: 'invalid' as any }],
        'postgres',
      );
      expect.unreachable('expected ValidationException');
    } catch (err: any) {
      expect(err.details?.code).toBe('SCHEMA_COLUMN_OPTIONS_INVALID');
    }

    expect(() =>
      assertRuntimeNestedMetadataIdsOwned(
        'update',
        { columns: [{ id: 1, name: 'title' }], relations: [] },
        { columns: [{ id: 999, name: 'hijack' }], relations: [] },
      ),
    ).toThrow(/not owned/i);
    expect(() =>
      assertRuntimeNestedMetadataIdsOwned(
        'create',
        undefined,
        { columns: [{ id: 1, name: 'title' }], relations: [] },
      ),
    ).toThrow(/cannot be supplied/i);
    expect(() =>
      assertRuntimeNestedMetadataIdsOwned(
        'update',
        { columns: [], relations: [{ id: 2, propertyName: 'author' }] },
        { columns: [], relations: [{ id: 888, propertyName: 'hijack' }] },
      ),
    ).toThrow(/not owned/i);
  });

  it('S2#1 + S2#5 + S2#6: enforces GuardAlertService backoff/drop/onDestroy, shutdown order, and BaseCacheService serialization', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    vi.useFakeTimers();

    const insertMany = vi
      .fn()
      .mockRejectedValueOnce(new Error('transient db outage'))
      .mockResolvedValue([]);
    const guardAlert = new GuardAlertService({
      queryBuilderService: { insert: vi.fn(), insertMany } as any,
    });
    guardAlert.recordAlert({
      scope: 'ip',
      scopeKey: '1.2.3.1',
      routePath: '/x',
      method: 'GET',
      errorCode: 'RATE_LIMIT_EXCEEDED',
      guardName: 'g',
    });
    guardAlert.recordAlert({
      scope: 'ip',
      scopeKey: '1.2.3.2',
      routePath: '/x',
      method: 'GET',
      errorCode: 'RATE_LIMIT_EXCEEDED',
      guardName: 'g',
    });
    await guardAlert.flush();
    expect(insertMany).toHaveBeenCalledTimes(1);
    expect((guardAlert as any).consecutiveFailures).toBe(1);
    expect((guardAlert as any).queue).toHaveLength(0);

    for (let i = 0; i < 100; i++) {
      guardAlert.recordAlert({
        scope: 'ip',
        scopeKey: `10.0.0.${i}`,
        routePath: '/x',
        method: 'GET',
        errorCode: 'RATE_LIMIT_EXCEEDED',
        guardName: 'g',
      });
    }
    expect(insertMany).toHaveBeenCalledTimes(1);
    expect((guardAlert as any).flushTimer).toBeDefined();
    await guardAlert.onDestroy();
    expect((guardAlert as any).flushTimer).toBeUndefined();
    expect(insertMany).toHaveBeenCalledTimes(2);

    vi.useRealTimers();

    const events: string[] = [];
    const container = {
      cradle: {
        redis: { quit: vi.fn(async () => events.push('redis.quit')), disconnect: vi.fn() },
        flowExecutionQueueService: { onDestroy: vi.fn(async () => { events.push('flow.stop'); }) },
        guardAlertService: { onDestroy: vi.fn(async () => { events.push('guard.alert.stop'); }) },
        queryBuilderService: { flushBatchInserts: vi.fn(async () => { events.push('batch.flush'); }) },
        runtimeLogWriterService: { onDestroy: vi.fn(async () => { events.push('log.stop'); }) },
      },
      dispose: vi.fn(async () => { events.push('dispose'); }),
    };
    await shutdown(container as any);
    expect(events.indexOf('guard.alert.stop')).toBeLessThan(events.indexOf('batch.flush'));

    class TestCache extends BaseCacheService<number[]> {
      readonly order: string[] = [];
      constructor() {
        super({ cacheIdentifier: 'test' as any, colorCode: '', cacheName: 'TestCache' });
        this.cache = [];
      }
      protected async loadFreshCacheData(): Promise<number[]> {
        return [];
      }
      protected getLogCount(): string {
        return '0';
      }
      protected getCount(): number {
        return this.cache.length;
      }
      protected override async applyPartialUpdate(payload: any): Promise<void> {
        const label = String(payload.ids?.[0]);
        this.order.push(`start:${label}`);
        if (label === '1') {
          await new Promise((r) => setTimeout(r, 15));
        }
        this.order.push(`end:${label}`);
      }
    }
    const cache = new TestCache();
    await Promise.all([
      cache.partialReload({ table: 't', ids: [1] } as any, false),
      cache.partialReload({ table: 't', ids: [2] } as any, false),
    ]);
    expect(cache.order).toEqual(['start:1', 'end:1', 'start:2', 'end:2']);
  });

  it('S3#5 + S3#6 + S3#7: handles DATE casing, guards simple insertMany relations/refs, and skips findOneAndUpdate when beforeSelect exists', async () => {
    expect(coerceTemporalContractValue('2026-01-02', 'DATE')).toBe('2026-01-02');

    const mongo = Object.create(MongoService.prototype) as any;
    mongo.mongoHookManagerService = {
      getHooks: () => ({
        beforeInsert: [vi.fn()],
        afterUpdate: [vi.fn()],
        beforeSelect: [vi.fn()],
      }),
      runHooks: vi.fn(async (_type: string, _col: string, data: any) => data),
    };
    mongo.fieldPermissionContext = new AsyncLocalStorage();
    mongo.appTxSessionAls = new AsyncLocalStorage();
    mongo.runtimeRegistryService = {
      lookupTableByName: (name: string) =>
        name === 'one_to_one_table'
          ? {
              columns: [{ name: 'title', type: 'varchar' }],
              relations: [
                {
                  propertyName: 'profile',
                  type: 'one-to-one',
                  targetTableName: 'profiles',
                },
              ],
            }
          : {
              columns: [{ name: 'title', type: 'varchar' }],
              relations: [
                {
                  propertyName: 'author',
                  type: 'many-to-one',
                  targetTableName: 'users',
                },
              ],
            },
    };

    const oneToOneFallback = await mongo.prepareSimpleInsertManyRows(
      'one_to_one_table',
      [{ profile: new ObjectId().toHexString() }],
    );
    expect(oneToOneFallback).toBeNull();

    const extraKeysFallback = await mongo.prepareSimpleInsertManyRows(
      'm2o_table',
      [{ author: { id: new ObjectId().toHexString(), name: 'x' } }],
    );
    expect(extraKeysFallback).toBeNull();

    const findOneAndUpdate = vi.fn();
    const updateOneMock = vi.fn(async () => ({ acknowledged: true, modifiedCount: 1 }));
    mongo.collection = vi.fn(() => ({ findOneAndUpdate, updateOne: updateOneMock }));
    mongo.ioSignal = () => ({});
    mongo.findOne = vi.fn(async () => ({ _id: '1', title: 'ok' }));

    const updated = await mongo.updateOne(
      'm2o_table',
      new ObjectId().toHexString(),
      { title: 'ok' },
    );
    expect(findOneAndUpdate).not.toHaveBeenCalled();
    expect(updateOneMock).toHaveBeenCalledTimes(1);
    expect(mongo.findOne).toHaveBeenCalledTimes(1);
    expect(updated).toEqual({ _id: '1', title: 'ok' });
  });
});
