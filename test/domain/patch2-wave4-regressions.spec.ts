import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { resolve } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { AuthenticationService } from '../../src/domain/auth/services/authentication.service';
import { SessionCleanupService } from '../../src/domain/auth/services/session-cleanup.service';
import { SystemSafetyAuditorService } from '../../src/domain/policy/services/system-safety-auditor.service';
import { repairSqlSystemPhysicalTarget } from '../../src/engines/bootstrap/utils/sql-system-physical-healing.util';
import { RedisCacheService } from '../../src/engines/cache/services/redis-cache.service';
import { KnexService } from '../../src/engines/knex/knex.service';
import { SqlPoolClusterCoordinatorService } from '../../src/engines/knex/services/sql-pool-cluster-coordinator.service';
import { CascadeHandler } from '../../src/engines/knex/utils/cascade-handler';
import { buildExpressApp } from '../../src/express-app';
import { RuntimeLogWriterService } from '../../src/modules/admin/services/runtime-log-writer.service';
import { DynamicApiTableValidationService } from '../../src/modules/dynamic-api/services/table-validation.service';
import { DynamicResolver } from '../../src/modules/graphql/resolvers/dynamic.resolver';
import {
  createCacheQueryTracingProxy,
  runWithCacheVerboseTrace,
} from '../../src/shared/cache-verbose-trace';
import { DatabaseConfigService } from '../../src/shared/services';
import { loadUserWithRoles } from '../../src/shared/utils/load-user-with-role.util';
import { sanitizeFieldPermissionsResult } from '../../src/shared/utils/sanitize-field-permissions.util';
import { compileScriptSource } from '../../src/shared/utils/script-code.util';
import {
  isTypeScriptCompilerLoaded,
  unloadTypeScriptCompiler,
} from '../../src/shared/utils/typescript-compiler.util';

describe('Wave 4 performance and S1#9 regressions', () => {
  it('deserializes strings with exact JSON.parse parity without throwing on plain strings', () => {
    const deserialize = (RedisCacheService.prototype as any).deserialize as (
      v: string | null,
    ) => unknown;

    const samples: Array<string | null> = [
      null,
      '',
      ' ',
      '550e8400-e29b-41d4-a716-446655440000',
      '2026-12-17T09:00:00.000Z',
      'rev_abc123',
      'true',
      'true ',
      ' false',
      'false',
      'null',
      'nullish',
      '0',
      '-0',
      '42',
      '3.14e-2',
      '123abc',
      '01',
      '-',
      '{"a":1}',
      '{bad',
      '[1,2]',
      '"hi"',
      '  42',
    ];

    const reference = (value: string | null): unknown => {
      if (value === null) return null;
      try {
        return JSON.parse(value);
      } catch {
        return value;
      }
    };

    for (const input of samples) {
      expect(deserialize.call(null, input)).toEqual(reference(input));
    }
  });

  it('keeps total < 0 drift clamp separate from zcard == 0 metaTtl reset in quota Lua scripts', () => {
    const source = readFileSync(
      resolve(__dirname, '../../src/engines/cache/services/redis-cache.service.ts'),
      'utf8',
    );
    expect(source).not.toMatch(/if\s+total\s*<\s*0\s+or\s+redis\.call\("zcard",\s*lruKey\)\s*==\s*0\s+then/);
    expect(source.match(/if\s+redis\.call\("zcard",\s*lruKey\)\s*==\s*0\s+then/g)?.length).toBeGreaterThanOrEqual(3);
  });

  it('resolves headers case-insensitively and preserves duplicate/array/Headers semantics', () => {
    const resolveHeaders = (
      AuthenticationService.prototype as any
    ).resolveHeaderCredentials as (headers: unknown) => {
      hasCredential: boolean;
      patToken: string | null;
      authorization: string | null;
    };

    expect(
      resolveHeaders({
        Host: 'example.com',
        Authorization: 'Bearer a.b.c',
      }),
    ).toEqual({
      hasCredential: true,
      patToken: null,
      authorization: 'Bearer a.b.c',
    });

    expect(
      resolveHeaders({
        authorization: 'Bearer a.b.c',
        Authorization: 'Bearer d.e.f',
      }),
    ).toEqual({
      hasCredential: true,
      patToken: null,
      authorization: null,
    });

    expect(
      resolveHeaders({
        authorization: ['Bearer a.b.c'],
      }),
    ).toEqual({
      hasCredential: true,
      patToken: null,
      authorization: null,
    });

    const webHeaders = new Headers({ 'x-enfyra-pat': 'efy_pat_secret123' });
    expect(resolveHeaders(webHeaders)).toEqual({
      hasCredential: true,
      patToken: 'efy_pat_secret123',
      authorization: null,
    });
  });

  it('reuses already-hydrated roles and fetches only stub roles in order', async () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const uid = '6dcaf98d-07a0-4d7e-88ad-87dd1e3b113d';

    const findOneAllHydrated = vi.fn(async ({ table }: any) => {
      if (table === 'enfyra_user') {
        return {
          id: uid,
          roles: [
            { id: 1, name: 'Admin' },
            { id: 2, name: 'Editor' },
          ],
        };
      }
      return null;
    });
    const hydratedUser = await loadUserWithRoles(
      { isMongoDb: () => false, findOne: findOneAllHydrated } as any,
      uid,
    );
    expect(findOneAllHydrated).toHaveBeenCalledTimes(1);
    expect(hydratedUser.roles).toEqual([
      { id: 1, name: 'Admin' },
      { id: 2, name: 'Editor' },
    ]);

    const findOneMixed = vi.fn(async ({ table, where }: any) => {
      if (table === 'enfyra_user') {
        return {
          id: uid,
          roles: [{ id: 1, name: 'Admin' }, { id: 2 }, { id: 2, name: 'Editor' }],
        };
      }
      if (table === 'enfyra_role') return { id: where.id, name: 'Fetched' };
      return null;
    });
    const dedupedMixed = await loadUserWithRoles(
      { isMongoDb: () => false, findOne: findOneMixed } as any,
      uid,
    );
    expect(findOneMixed).toHaveBeenCalledTimes(1);
    expect(dedupedMixed.roles).toEqual([
      { id: 1, name: 'Admin' },
      { id: 2, name: 'Editor' },
    ]);

    const findStubOnly = vi.fn(async ({ table }: any) => {
      if (table === 'enfyra_user') {
        return {
          id: uid,
          roles: [{ id: 1, name: 'Admin' }, { id: 2 }],
        };
      }
      if (table === 'enfyra_role') return { id: 2, name: 'Member' };
      return null;
    });
    const mixedFetched = await loadUserWithRoles(
      { isMongoDb: () => false, findOne: findStubOnly } as any,
      uid,
    );
    expect(findStubOnly).toHaveBeenCalledTimes(2);
    expect(mixedFetched.roles).toEqual([
      { id: 1, name: 'Admin' },
      { id: 2, name: 'Member' },
    ]);
  });

  it('skips DB queries on update/delete for isSingleRecord and projects pk with limit 1 on create', async () => {
    const find = vi.fn(async () => ({ data: [] }));
    const svc = new DynamicApiTableValidationService({
      queryBuilderService: {
        getPkField: () => 'id',
        find,
      } as any,
    });
    const tableMetadata = { isSingleRecord: true };

    await svc.assertTableValid({
      operation: 'update',
      tableName: 'site_settings',
      tableMetadata,
    });
    expect(find).not.toHaveBeenCalled();

    await expect(
      svc.assertTableValid({
        operation: 'delete',
        tableName: 'site_settings',
        tableMetadata,
      }),
    ).rejects.toThrow(/single-record table/i);
    expect(find).not.toHaveBeenCalled();

    await svc.assertTableValid({
      operation: 'create',
      tableName: 'site_settings',
      tableMetadata,
    });
    expect(find).toHaveBeenCalledTimes(1);
    expect(find).toHaveBeenCalledWith({
      table: 'site_settings',
      fields: ['id'],
      limit: 1,
      unordered: true,
    });

    find.mockResolvedValueOnce({ data: [{ id: 1 }] } as any);
    await expect(
      svc.assertTableValid({
        operation: 'create',
        tableName: 'site_settings',
        tableMetadata,
      }),
    ).rejects.toThrow(/already has a record/i);
  });

  it('sanitizes field permissions identically with sync and async policy readers', async () => {
    const metadata = {
      tables: new Map([
        [
          'articles',
          {
            columns: [
              { name: 'id', isPrimary: true, isPublished: true },
              { name: 'title', isPrimary: false, isPublished: true },
              { name: 'secret', isPrimary: false, isPublished: false },
              { name: 'salary', isPrimary: false, isPublished: true },
              { name: 'status', isPrimary: false, isPublished: true },
            ],
            relations: [
              {
                propertyName: 'author',
                targetTableName: 'authors',
                isPublished: true,
              },
              {
                propertyName: 'hiddenRel',
                targetTableName: 'authors',
                isPublished: false,
              },
            ],
          },
        ],
        [
          'authors',
          {
            columns: [
              { name: 'id', isPrimary: true, isPublished: true },
              { name: 'name', isPrimary: false, isPublished: true },
              { name: 'ssn', isPrimary: false, isPublished: false },
            ],
            relations: [],
          },
        ],
      ]),
    };

    const compiledPolicies = [
      {
        rules: [
          {
            isEnabled: true,
            tableName: 'articles',
            columnName: 'salary',
            action: 'read',
            effect: 'deny',
            roleId: '2',
            allowedUserIds: [],
            condition: { status: { _eq: 'locked' } },
          },
        ],
      },
    ];

    const rows = [
      {
        id: 1,
        title: 'Public',
        secret: 's1',
        salary: 100,
        status: 'locked',
        author: { id: 9, name: 'Alice', ssn: '999' },
        hiddenRel: { id: 8, name: 'Bob', ssn: '888' },
      },
      {
        id: 2,
        title: 'Open',
        secret: 's2',
        salary: 200,
        status: 'open',
        author: { id: 10, name: 'Carol', ssn: '777' },
      },
    ];

    const user = { id: 5, roles: [{ id: 2 }], isRootAdmin: false };
    const syncReader = {
      getFieldPermissionPoliciesFor: () => compiledPolicies as any,
    };
    const asyncReader = {
      getFieldPermissionPoliciesFor: async () => {
        await Promise.resolve();
        return compiledPolicies as any;
      },
    };

    const requested = {
      includeAll: false,
      columns: new Set(['id', 'title', 'salary', 'author', 'hiddenRel', 'secret']),
      relations: new Set(['author', 'hiddenRel']),
      deep: {
        author: {
          includeAll: true,
        },
      },
    };

    const syncOut = await sanitizeFieldPermissionsResult({
      value: rows,
      tableName: 'articles',
      user,
      action: 'read',
      fieldPermissionPolicyReader: syncReader,
      metadata,
      requested,
    });

    const asyncOut = await sanitizeFieldPermissionsResult({
      value: rows,
      tableName: 'articles',
      user,
      action: 'read',
      fieldPermissionPolicyReader: asyncReader,
      metadata,
      requested,
    });

    expect(syncOut).toEqual([
      {
        id: 1,
        title: 'Public',
        author: { id: 9, name: 'Alice' },
      },
      {
        id: 2,
        title: 'Open',
        salary: 200,
        author: { id: 10, name: 'Carol' },
      },
    ]);
    expect(asyncOut).toEqual(syncOut);
  });

  it('invokes Express query parser at most once per request and skips empty URLs', async () => {
    const routes = [
      {
        path: '/ok',
        route: { path: '/ok' },
        availableMethods: [{ name: 'GET' }],
        publicMethods: [{ name: 'GET' }],
        methodConfigs: [
          { available: true, isPublic: true, method: { name: 'GET' } },
        ],
        handlers: [],
        preHooks: [],
        postHooks: [],
      },
    ];
    const matchedRoute = {
      params: {},
      route: routes[0],
    };
    let capturedQuery: unknown;
    const cradle: any = {
      runtimeRegistryService: {
        getCorsOriginPolicy: () => undefined,
        getMaxRequestBodySizeBytes: () => 1024 * 1024,
        getMaxUploadFileSizeBytes: () => 1024 * 1024,
        requireRoutes: () => routes,
        getGuardsForRoute: () => [],
      },
      runtimeMetricsCollectorService: {
        recordRequest: () => undefined,
        runWithQueryContext: async (_ctx: string, cb: () => void) => cb(),
      },
      runtimeSchemaActivationGateService: { isBlocked: () => false },
      routeCacheService: {
        matchRoute: async () => matchedRoute,
        getRouteEngine: () => ({
          find: (_method: string, pathName: string) =>
            pathName === '/ok' ? matchedRoute : null,
        }),
      },
      repoRegistryService: { createReposProxy: () => ({}) },
      uploadFileHelper: { createStorageHelper: () => ({}) },
      rateLimitService: { check: () => undefined, reset: () => undefined, status: () => undefined },
      flowService: { trigger: () => undefined },
      dynamicContextFactory: {
        createHttp: (req: any) => ({
          $body: req.body || {},
          $helpers: {},
          $query: req.query || {},
          $share: { $logs: [] },
          $req: { headers: req.headers, rawBody: req.rawBody, ip: '127.0.0.1' },
        }),
      },
      guardCacheBuilder: { ensureGuardsLoaded: () => undefined },
      guardEvaluatorService: { evaluateGuard: async () => ({ allowed: true }) },
      guardAlertService: { recordAlert: () => undefined },
      authenticationService: { authenticate: async () => null },
      queryBuilderService: {},
      cacheService: {},
      eventEmitter: { emit: () => undefined },
      envService: { get: () => 'secret' },
      policyService: { checkRequestAccess: () => ({ allow: true }) },
      executorEngineService: { register: () => undefined, runBatch: () => undefined },
      dynamicService: {
        runHandler: async (req: any) => {
          capturedQuery = req.query;
          return { ok: true };
        },
      },
      graphqlService: { getYogaApp: () => (_req: any, _res: any, next: any) => next() },
    };
    const app = buildExpressApp({
      cradle,
      createScope: () => ({
        cradle,
        register: vi.fn(),
        dispose: async () => undefined,
      }),
    } as any);

    const parserSpy = vi.fn(app.get('query parser'));
    app.set('query parser', parserSpy);

    const server = createServer(app);
    await new Promise<void>((res) => server.listen(0, '127.0.0.1', () => res()));
    const address = server.address();
    const base =
      address && typeof address !== 'string'
        ? `http://127.0.0.1:${address.port}`
        : '';
    try {
      const r1 = await fetch(`${base}/ok?a=1&debugMode=false`);
      expect(r1.status).toBe(200);
      expect(parserSpy).toHaveBeenCalledTimes(1);
      expect((capturedQuery as any).a).toBe('1');

      parserSpy.mockClear();
      const r2 = await fetch(`${base}/ok`);
      expect(r2.status).toBe(200);
      expect(parserSpy).not.toHaveBeenCalled();
    } finally {
      await new Promise<void>((res, rej) =>
        server.close((e) => (e ? rej(e) : res())),
      );
    }
  });

  it('short-circuits relation scan on plain tables in SystemSafetyAuditorService while enforcing system rules', async () => {
    const getAllRelationFieldsWithInverse = vi.fn(async () => ['relA']);
    const find = vi.fn(async () => ({ data: [] }));
    const tables = new Map<string, any>([
      ['orders', { name: 'orders', columns: [{ name: 'id' }, { name: 'isSystem' }] }],
      ['enfyra_route', { name: 'enfyra_route', columns: [{ name: 'isSystem' }] }],
    ]);
    const auditor = new SystemSafetyAuditorService({
      commonService: { assertNoSystemFlagDeep: vi.fn() } as any,
      runtimeRegistryService: {
        requireMetadata: () => ({ tables }),
        getMetadata: () => ({ tables }),
      } as any,
      schemaMigrationValidatorService: {
        getAllRelationFieldsWithInverse,
        getChangedFields: vi.fn(() => ['description']),
        getJsonFields: vi.fn(async () => []),
        excludeJsonFields: (d: any) => d,
        getAllowedFields: (f: string[]) => f,
      } as any,
      queryBuilderService: { find, getPkField: () => 'id' } as any,
    });

    await auditor.assertSystemSafe({
      operation: 'update',
      tableName: 'orders',
      data: { total: 42 },
      existing: { id: 1, total: 10 },
    });
    expect(getAllRelationFieldsWithInverse).not.toHaveBeenCalled();
    expect(find).not.toHaveBeenCalled();

    await expect(
      auditor.assertSystemSafe({
        operation: 'create',
        tableName: 'orders',
        data: { isSystem: true },
        existing: null,
      }),
    ).rejects.toThrow(/isSystem = true/i);

    await expect(
      auditor.assertSystemSafe({
        operation: 'delete',
        tableName: 'orders',
        data: {},
        existing: { id: 1, isSystem: true },
      }),
    ).rejects.toThrow(/Cannot delete system record/i);

    await expect(
      auditor.assertSystemSafe({
        operation: 'create',
        tableName: 'enfyra_audit',
        data: {},
        existing: null,
      }),
    ).rejects.toThrow(/read-only/i);

    await expect(
      auditor.assertSystemSafe({
        operation: 'create',
        tableName: 'enfyra_graphql_operation',
        data: {},
        existing: null,
      }),
    ).rejects.toThrow(/immutable/i);

    await auditor.assertSystemSafe({
      operation: 'update',
      tableName: 'enfyra_route',
      data: { description: 'ok' },
      existing: { id: 1, isSystem: true, handlers: [] },
    });
    expect(getAllRelationFieldsWithInverse).toHaveBeenCalledTimes(2);
  });

  it('caches wrappers in createCacheQueryTracingProxy and invalidates on target method replacement', async () => {
    const target = {
      find: vi.fn((arg: number) => arg * 2),
    };
    const proxy = createCacheQueryTracingProxy(target);

    const ref1 = proxy.find;
    const ref2 = proxy.find;
    expect(ref1).toBe(ref2);

    const offResult = proxy.find(21);
    expect(offResult).toBe(42);

    target.find = vi.fn((arg: number) => arg * 3);
    const ref3 = proxy.find;
    expect(ref3).not.toBe(ref1);
    expect(proxy.find(10)).toBe(30);

    await expect(
      runWithCacheVerboseTrace(
        { cacheName: 'meta', cacheIdentifier: 'meta', reloadType: 'full' },
        async () => proxy.find(7),
      ),
    ).resolves.toBe(21);
  });

  it('skips M2M junction delete and O2M select during insert in CascadeHandler but keeps them on update', async () => {
    const metadata = {
      tables: new Map([
        [
          'posts',
          {
            relations: [
              {
                type: 'many-to-many',
                propertyName: 'tags',
                junctionTableName: 'posts_tags',
                junctionSourceColumn: 'post_id',
                junctionTargetColumn: 'tag_id',
                targetTableName: 'tags',
              },
              {
                type: 'one-to-many',
                propertyName: 'comments',
                targetTableName: 'comments',
                foreignKeyColumn: 'post_id',
              },
            ],
          },
        ],
      ]),
    };

    const deleteSpy = vi.fn(async () => 0);
    const selectSpy = vi.fn(async () => []);
    const insertSpy = vi.fn(async () => [1]);
    const updateSpy = vi.fn(async () => 1);
    const knexMock: any = () => {
      const b: any = {
        where: () => b,
        whereIn: () => b,
        select: selectSpy,
        delete: deleteSpy,
        insert: () => ({ returning: insertSpy, then: (r: any) => r([1]) }),
        update: updateSpy,
      };
      return b;
    };
    knexMock.client = { config: { client: 'pg' } };

    const handler = new CascadeHandler(
      knexMock,
      { getMetadata: () => metadata } as any,
      { warn: vi.fn(), log: vi.fn(), error: vi.fn() } as any,
    );

    const insertMap = new Map<string, any>([
      [
        'posts',
        {
          operation: 'insert',
          relationData: { tags: [1, 2], comments: [{ id: 10 }] },
        },
      ],
    ]);
    await handler.handleCascadeRelations('posts', 5, insertMap, knexMock);
    expect(deleteSpy).not.toHaveBeenCalled();
    expect(selectSpy).not.toHaveBeenCalled();
    expect(updateSpy).toHaveBeenCalledTimes(1);

    const updateMap = new Map<string, any>([
      [
        'posts',
        {
          operation: 'update',
          relationData: { tags: [1, 2], comments: [{ id: 10 }] },
        },
      ],
    ]);
    await handler.handleCascadeRelations('posts', 5, updateMap, knexMock);
    expect(deleteSpy).toHaveBeenCalledTimes(1);
    expect(selectSpy).toHaveBeenCalledTimes(1);
  });

  it('memoizes DAG nodes and breaks cycles in DynamicResolver.sanitizeResult', () => {
    const fakeResolver = {
      sanitizeResult: (DynamicResolver.prototype as any).sanitizeResult,
    };
    const sanitize = fakeResolver.sanitizeResult.bind(fakeResolver);

    let dag: any = { id: 0, createdAt: new Date('2026-06-01T00:00:00.000Z') };
    for (let i = 1; i <= 24; i++) {
      dag = { left: dag, right: dag };
    }
    const sanitized = sanitize(dag);
    expect(sanitized.left).toBe(sanitized.right);

    let leaf = sanitized;
    for (let i = 0; i < 24; i++) leaf = leaf.left;
    expect(leaf.createdAt).toBe('2026-06-01T00:00:00.000Z');

    const cyclic: any = { name: 'node' };
    cyclic.self = cyclic;
    const sanitizedCyclic = sanitize(cyclic);
    expect(sanitizedCyclic.name).toBe('node');
    expect(sanitizedCyclic.self).toBe(sanitizedCyclic);
  });

  it('skips row scan in KnexService.parseResult for scalar tables while preserving afterSelect hooks and _definition nesting', async () => {
    const runHooks = vi.fn(async (_phase: string, _tbl: string, data: any) => data);
    const makeSvc = (tables: Map<string, any>) => {
      const svc: any = {
        parseDescriptorCache: new WeakMap(),
        lazyRef: { runtimeRegistryService: { getMetadata: () => ({ tables }) } },
        hookManager: { runHooks },
        getActiveParseDescriptor: (KnexService.prototype as any).getActiveParseDescriptor,
        resolveActiveRelationTarget: (KnexService.prototype as any).resolveActiveRelationTarget,
        parseRecordSync: (KnexService.prototype as any).parseRecordSync,
      };
      svc.parseResult = (KnexService.prototype as any).parseResult.bind(svc);
      return svc;
    };

    const plainSvc = makeSvc(
      new Map([
        [
          'items',
          {
            columns: [{ name: 'id', type: 'int' }, { name: 'title', type: 'varchar' }],
            relations: [],
          },
        ],
      ]),
    );
    const spyParseRecord = vi.spyOn(plainSvc, 'parseRecordSync');
    const rows = [{ id: 1, title: 'A' }];
    const outPlain = await plainSvc.parseResult(rows, 'items', true);
    expect(spyParseRecord).not.toHaveBeenCalled();
    expect(runHooks).toHaveBeenCalledWith('afterSelect', 'items', rows);
    expect(outPlain).toBe(rows);

    const defSvc = makeSvc(
      new Map([
        [
          'items',
          {
            columns: [{ name: 'id', type: 'int' }],
            relations: [],
          },
        ],
        [
          'widget_definition',
          {
            columns: [{ name: 'config', type: 'simple-json' }],
            relations: [],
          },
        ],
      ]),
    );
    const outDef = await defSvc.parseResult(
      [{ id: 1, widget_definition: { id: 10, config: '{"x":9}' } }],
      'items',
      false,
    );
    expect(outDef[0].widget_definition.config).toEqual({ x: 9 });
  });

  it('caches PG max_connections in SqlPoolClusterCoordinatorService but re-queries MySQL', async () => {
    const createCoordinator = (isPostgres: boolean) => {
      const raw = vi.fn(async () =>
        isPostgres ? { rows: [{ v: 150 }] } : [[{ Value: '150' }]],
      );
      const coord: any = new SqlPoolClusterCoordinatorService({
        redis: {
          zremrangebyscore: async () => 0,
          zcard: async () => 1,
          zrange: async () => [],
          zadd: async () => 1,
          pexpire: async () => 1,
          pipeline: () => ({
            zadd() { return this; },
            pexpire() { return this; },
            exec: async () => [],
          }),
        } as any,
        envService: { get: () => undefined } as any,
        databaseConfigService: {
          isMongoDb: () => false,
          isPostgres: () => isPostgres,
          isMySql: () => !isPostgres,
          getDbType: () => (isPostgres ? 'postgres' : 'mysql'),
        } as any,
        instanceService: { getInstanceId: () => 'inst-1' } as any,
        knexService: {
          raw,
          coordinatesPoolViaReplication: () => false,
          applyCoordinatedPoolMax: vi.fn(),
        } as any,
        eventEmitter: { once: () => undefined } as any,
      });
      coord.redis = coord._redis;
      return { coord, raw };
    };

    const pg = createCoordinator(true);
    await pg.coord.reconcilePool();
    await pg.coord.reconcilePool();
    expect(pg.raw).toHaveBeenCalledTimes(1);

    const mysql = createCoordinator(false);
    await mysql.coord.reconcilePool();
    await mysql.coord.reconcilePool();
    expect(mysql.raw).toHaveBeenCalledTimes(2);
  });

  it('deletes expired sessions in batches of 200 via deleteMany and falls back to per-row delete on error', async () => {
    const ids250 = Array.from({ length: 250 }, (_, i) => ({ id: i + 1 }));
    let offset = 0;
    const find = vi.fn(async ({ limit }: any) => {
      const slice = ids250.slice(offset, offset + limit);
      return { data: slice };
    });
    const deleteMany = vi.fn(async (_t: string, ids: any[]) => {
      offset += ids.length;
      return ids.length;
    });
    const singleDelete = vi.fn(async () => 1);
    const svc = new SessionCleanupService({
      queryBuilderService: {
        getPkField: () => 'id',
        find,
        deleteMany,
        delete: singleDelete,
      } as any,
      cleanupQueue: {} as any,
      envService: { get: () => undefined } as any,
      cacheService: {} as any,
    });

    const res = await svc.process({} as any);
    expect(res).toEqual({ deleted: 250 });
    expect(deleteMany).toHaveBeenCalledTimes(2);
    expect(deleteMany.mock.calls[0]?.[1]).toHaveLength(200);
    expect(deleteMany.mock.calls[1]?.[1]).toHaveLength(50);
    expect(singleDelete).not.toHaveBeenCalled();

    let remaining = 3;
    const fallbackSvc = new SessionCleanupService({
      queryBuilderService: {
        getPkField: () => 'id',
        find: vi.fn(async () => ({
          data: remaining > 0 ? [{ id: 1 }, { id: 2 }, { id: 3 }] : [],
        })),
        deleteMany: vi.fn(async () => {
          throw new Error('bulk failed');
        }),
        delete: vi.fn(async () => {
          remaining--;
          return 1;
        }),
      } as any,
      cleanupQueue: {} as any,
      envService: { get: () => undefined } as any,
      cacheService: {} as any,
    });
    const fallbackRes = await fallbackSvc.process({} as any);
    expect(fallbackRes).toEqual({ deleted: 3 });

    const concurrentSingleDelete = vi.fn(async () => 1);
    const concurrentSvc = new SessionCleanupService({
      queryBuilderService: {
        getPkField: () => 'id',
        find: vi.fn(async () => ({ data: [{ id: 1 }, { id: 2 }] })),
        deleteMany: vi.fn(async () => 0),
        delete: concurrentSingleDelete,
      } as any,
      cleanupQueue: {} as any,
      envService: { get: () => undefined } as any,
      cacheService: {} as any,
    });
    const concurrentRes = await concurrentSvc.process({} as any);
    expect(concurrentRes).toEqual({ deleted: 0 });
    expect(concurrentSingleDelete).not.toHaveBeenCalled();
  });

  it('applies 60s cleanup backoff in RuntimeLogWriterService when more rows remain', async () => {
    const ids500 = Array.from({ length: 500 }, (_, i) => ({ id: i + 1 }));
    const queryBuilderChain: any = {
      where: () => queryBuilderChain,
      whereIn: () => queryBuilderChain,
      select: () => queryBuilderChain,
      limit: () => queryBuilderChain,
      delete: () => queryBuilderChain,
      timeout: async () => ids500,
    };
    const knex: any = () => queryBuilderChain;
    knex.schema = { hasTable: async () => false };

    const writer: any = new RuntimeLogWriterService({
      knexService: { getUnscopedWriteKnex: () => knex } as any,
      mongoService: {} as any,
      databaseConfigService: { isMongoDb: () => false } as any,
      instanceService: {} as any,
    });

    const before = Date.now();
    await writer.writeBatch();
    const after = Date.now();
    expect(writer.lastCleanup).toBeGreaterThanOrEqual(before - 3600_000 + 60_000 - 10);
    expect(writer.lastCleanup).toBeLessThanOrEqual(after - 3600_000 + 60_000 + 10);
    expect(after - writer.lastCleanup).toBeLessThan(3600_000);
  });

  it('validates JavaScript syntax via AsyncFunction without loading typescript', () => {
    unloadTypeScriptCompiler();
    expect(isTypeScriptCompilerLoaded()).toBe(false);

    expect(compileScriptSource('const x = 1; // trailing comment', 'javascript')).toBe(
      'const x = 1; // trailing comment',
    );
    expect(compileScriptSource('await Promise.resolve(1);', 'javascript')).toBe(
      'await Promise.resolve(1);',
    );
    expect(() =>
      compileScriptSource('const x: string = "a";', 'javascript'),
    ).toThrow();
    expect(() =>
      compileScriptSource('return ;;; }', 'javascript'),
    ).toThrow();
    expect(isTypeScriptCompilerLoaded()).toBe(false);
  });

  it('fetches current schema once per clean table in repairSqlSystemPhysicalTarget and re-fetches once after enum repair', async () => {
    let schemaReads = 0;
    const rawWrites: string[] = [];
    const makeKnex = (enumValues: string[] | null) => {
      const fn: any = () => ({
        distinct: () => ({
          whereNotNull: async () => [],
        }),
      });
      fn.client = { config: { client: 'pg' } };
      fn.schema = {
        hasTable: async () => true,
        hasColumn: async () => true,
        alterTable: async () => undefined,
      };
      fn.raw = async (sql: string) => {
        const s = String(sql);
        if (s.includes('information_schema.columns') && s.includes('enum_values')) {
          schemaReads++;
          return {
            rows: [
              { name: 'id', type: 'integer', isNullable: 'NO', defaultValue: "nextval('x')", enum_values: null },
              {
                name: 'kind',
                type: enumValues ? 'USER-DEFINED' : 'character varying',
                isNullable: 'NO',
                defaultValue: null,
                enum_values: enumValues,
              },
              { name: 'createdAt', type: 'timestamp with time zone', isNullable: 'YES', defaultValue: 'now()', enum_values: null },
              { name: 'updatedAt', type: 'timestamp with time zone', isNullable: 'YES', defaultValue: 'now()', enum_values: null },
            ],
          };
        }
        if (s.includes('information_schema.columns')) {
          return {
            rows: [
              {
                data_type: 'character varying',
                udt_name: 'varchar',
                is_nullable: 'NO',
                column_default: null,
              },
            ],
          };
        }
        if (s.includes('CREATE TYPE') || s.includes('ALTER TABLE')) {
          rawWrites.push(s);
        }
        return { rows: [] };
      };
      return fn;
    };

    const cleanSnapshot = {
      enfyra_clean: {
        isSystem: true,
        columns: [
          { name: 'id', type: 'int', isPrimary: true, isNullable: false },
          { name: 'kind', type: 'varchar', isPrimary: false, isNullable: false },
        ],
        relations: [],
        indexes: [],
        uniques: [],
      },
    };
    schemaReads = 0;
    await repairSqlSystemPhysicalTarget(makeKnex(null), cleanSnapshot);
    expect(schemaReads).toBe(1);

    const enumSnapshot = {
      enfyra_enum_tbl: {
        isSystem: true,
        columns: [
          { name: 'id', type: 'int', isPrimary: true, isNullable: false },
          {
            name: 'kind',
            type: 'enum',
            options: ['a', 'b'],
            isPrimary: false,
            isNullable: false,
          },
        ],
        relations: [],
        indexes: [],
        uniques: [],
      },
    };
    schemaReads = 0;
    rawWrites.length = 0;
    await repairSqlSystemPhysicalTarget(makeKnex(null), enumSnapshot);
    expect(schemaReads).toBe(2);
    expect(rawWrites.length).toBeGreaterThanOrEqual(1);
  });
});
