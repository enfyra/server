import { EventEmitter2 } from 'eventemitter2';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  captureRawBody,
  clearRawBody,
} from '../../src/http/utils/raw-body-capture.util';
import {
  hasMaterializedContext,
  routeDetectMiddleware,
} from '../../src/http/middlewares/route-detect.middleware';
import { dynamicInterceptorBegin } from '../../src/http/middlewares/dynamic-interceptor.middleware';
import { DynamicContextFactory } from '../../src/shared/services/dynamic-context.factory';
import { DatabaseConfigService } from '../../src/shared/services/database-config.service';
import {
  clearLocalUserCacheForTesting,
  primeCachedUserSnapshot,
  withUserRequestContext,
} from '../../src/shared/utils/load-user-with-role.util';
import { matchRouteInRoutes } from '../../src/shared/utils/route-match.util';
import { RuntimeRegistryService } from '../../src/engines/cache/services/runtime-registry.service';
import { RouteCacheService } from '../../src/engines/cache/services/route-cache.service';
import { RuntimeScriptExecutorService } from '../../src/engines/cache/services/runtime-script-executor.service';
import { DynamicReadAuthorizationService } from '../../src/modules/dynamic-api/services/dynamic-read-authorization.service';
import { DynamicMutationLifecycleService } from '../../src/modules/dynamic-api/services/dynamic-mutation-lifecycle.service';
import { isMemoryLogEnabled } from '../../src/shared/utils/memory-log.util';
import { GraphqlService } from '../../src/modules/graphql/services/graphql.service';
import { CACHE_IDENTIFIERS } from '../../src/shared/utils/cache-events.constants';

describe('Wave 2 server hot-path and cache optimizations', () => {
  afterEach(() => {
    clearLocalUserCacheForTesting();
    vi.restoreAllMocks();
  });

  it('H1: captureRawBody decodes lazily and clearRawBody discards buffer without decoding', () => {
    const buf = Buffer.from('{"hello":"world"}', 'utf8');
    const toStringSpy = vi.spyOn(buf, 'toString');

    const req1: Record<string, any> = {};
    captureRawBody(req1 as never, {} as never, buf, 'utf8');
    expect(toStringSpy).not.toHaveBeenCalled();
    expect(req1.rawBody).toBe('{"hello":"world"}');
    expect(toStringSpy).toHaveBeenCalledOnce();
    expect(req1.rawBody).toBe('{"hello":"world"}');
    expect(toStringSpy).toHaveBeenCalledOnce();

    const buf2 = Buffer.from('{"skip":true}', 'utf8');
    const toStringSpy2 = vi.spyOn(buf2, 'toString');
    const req2: Record<string, any> = {};
    captureRawBody(req2 as never, {} as never, buf2, 'utf8');
    clearRawBody(req2 as never);
    expect(req2.rawBody).toBeUndefined();
    expect(toStringSpy2).not.toHaveBeenCalled();
  });

  it('H1+H3: routeDetectMiddleware defers context materialization and clears rawBody when unused', async () => {
    const registry = new RuntimeRegistryService({ eventEmitter: new EventEmitter2() });
    registry.activateSnapshots([
      {
        identifier: CACHE_IDENTIFIERS.ROUTE,
        version: 1,
        activatedAt: '',
        data: {
          methods: ['POST'],
          routes: [
            {
              id: 1,
              path: '/chat',
              isEnabled: true,
              mainTable: { id: 1, name: 'chat' },
              methodConfigs: [
                {
                  method: { name: 'POST' },
                  available: true,
                  needsRawBody: false,
                  handler: { logic: 'return { ok: true };' },
                  preHooks: [],
                  postHooks: [],
                },
              ],
            },
            {
              id: 2,
              path: '/webhook',
              isEnabled: true,
              methodConfigs: [
                {
                  method: { name: 'POST' },
                  available: true,
                  needsRawBody: true,
                  handler: { logic: 'return $req.rawBody;' },
                  preHooks: [],
                  postHooks: [],
                },
              ],
            },
          ],
        },
      },
      { identifier: CACHE_IDENTIFIERS.HELPER, version: 1, activatedAt: '', data: [] },
    ]);

    const createHttp = vi.spyOn(DynamicContextFactory.prototype, 'createHttp');
    const factory = new DynamicContextFactory({
      envService: { get: () => '' } as never,
      userCacheService: {} as never,
      websocketContextFactory: { createGlobalProxy: () => ({}) } as never,
    } as never);
    const mw = routeDetectMiddleware(
      registry,
      { createReposProxy: () => ({}) } as never,
      { createStorageHelper: () => ({}) } as never,
      {} as never,
      {} as never,
      factory,
    );

    const chatReq: Record<string, any> = {
      method: 'POST',
      path: '/chat',
      url: '/chat',
      headers: {},
      query: {},
      body: { a: 1 },
      socket: { remoteAddress: '127.0.0.1' },
    };
    const buf = Buffer.from('{"a":1}');
    const toStringSpy = vi.spyOn(buf, 'toString');
    captureRawBody(chatReq as never, {} as never, buf, 'utf8');
    await mw(chatReq, {} as never, vi.fn());
    expect(hasMaterializedContext(chatReq.routeData)).toBe(false);
    expect(createHttp).not.toHaveBeenCalled();
    expect(chatReq.rawBody).toBeUndefined();
    expect(toStringSpy).not.toHaveBeenCalled();

    chatReq.user = { id: 9 };
    chatReq._correlationId = 'corr-123';
    const ctx = chatReq.routeData.context;
    expect(hasMaterializedContext(chatReq.routeData)).toBe(true);
    expect(ctx.$user).toEqual({ id: 9 });
    expect(ctx.$api.request.correlationId).toBe('corr-123');
    expect('rawBody' in ctx.$req).toBe(false);

    const whReq: Record<string, any> = {
      method: 'POST',
      path: '/webhook',
      url: '/webhook',
      headers: {},
      query: {},
      body: { event: 'paid' },
      socket: { remoteAddress: '127.0.0.1' },
    };
    captureRawBody(whReq as never, {} as never, Buffer.from('{"event":"paid"}'), 'utf8');
    await mw(whReq, {} as never, vi.fn());
    expect(whReq.routeData.context.$req.rawBody).toBe('{"event":"paid"}');
  });

  it('H4-clone-only: withUserRequestContext reuses frozen roles array without cloning roles', () => {
    const roles = [{ id: 1, name: 'admin' }];
    const snapshot = { id: 7, roles };
    primeCachedUserSnapshot(7, snapshot, 'rev-1');
    expect(Object.isFrozen(snapshot.roles)).toBe(true);
    expect(Object.isFrozen(snapshot.roles[0])).toBe(true);

    const ctx1 = withUserRequestContext(snapshot, { tokenType: 'pat', tokenId: 1 });
    const ctx2 = withUserRequestContext(snapshot, { tokenType: 'pat', tokenId: 2 });
    expect(ctx1.roles).toBe(snapshot.roles);
    expect(ctx2.roles).toBe(snapshot.roles);
  });

  it('H5: RuntimeRegistryService.matchRoute matches matchRouteInRoutes across route shapes', () => {
    const routes = [
      { id: 1, path: '/v1/chat/completions', isEnabled: true, methodConfigs: [{ method: { name: 'POST' }, available: true }] },
      { id: 2, path: '/orders', isEnabled: true, methodConfigs: [{ method: { name: 'PATCH' }, available: true }, { method: { name: 'DELETE' }, available: true }] },
      { id: 3, path: '/orders/:id', isEnabled: true, methodConfigs: [{ method: { name: 'GET' }, available: true }] },
      { id: 4, path: '/orders/special', isEnabled: true, methodConfigs: [{ method: { name: 'GET' }, available: true }] },
      { id: 5, path: '/files/*', isEnabled: true, methodConfigs: [{ method: { name: 'GET' }, available: true }] },
      { id: 6, path: '/disabled', isEnabled: false, methodConfigs: [{ method: { name: 'GET' }, available: true }] },
    ];
    const registry = new RuntimeRegistryService({ eventEmitter: new EventEmitter2() });
    registry.activateSnapshots([
      { identifier: CACHE_IDENTIFIERS.ROUTE, version: 1, activatedAt: '', data: { routes, methods: ['GET', 'POST', 'PATCH', 'DELETE'] } },
    ]);

    const cases: Array<[string, string]> = [
      ['POST', '/v1/chat/completions'],
      ['POST', '/V1/CHAT/COMPLETIONS'],
      ['GET', '/orders/special'],
      ['GET', '/orders/42'],
      ['PATCH', '/orders/42'],
      ['DELETE', '/orders/abc%201'],
      ['GET', '/files/a/b/c.png'],
      ['GET', '/disabled'],
      ['GET', '/missing'],
    ];
    for (const [method, url] of cases) {
      expect(registry.matchRoute(method, url)).toEqual(
        matchRouteInRoutes(routes, method, url),
      );
    }
  });

  it('H6: runBatch passes minimal request object and dynamicInterceptorBegin skips hookless routes', async () => {
    let capturedReq: Record<string, any> | undefined;
    const svc = Object.create(RuntimeScriptExecutorService.prototype) as {
      getHelperState: () => { runtime: null; prelude: null };
      resolveKernelExecutorEngine: () => { runBatch: (r: Record<string, any>) => Promise<{ value: number; shortCircuit: boolean }> };
      supportsKernelPrelude: () => boolean;
      runBatch: (r: Record<string, any>) => Promise<{ value: number; shortCircuit: boolean }>;
    };
    svc.getHelperState = () => ({ runtime: null, prelude: null });
    svc.supportsKernelPrelude = () => false;
    svc.resolveKernelExecutorEngine = () => ({
      runBatch: async (r) => {
        capturedReq = r;
        return { value: 1, shortCircuit: false };
      },
    });
    const req = {
      socket: { secret: true },
      headers: { authorization: 'Bearer x' },
      routeData: { context: { $api: { request: { correlationId: 'c1' } } }, __codeBlocks: [] },
    };
    await svc.runBatch(req);
    expect(Object.keys(capturedReq ?? {})).toEqual(['routeData']);
    expect(Object.keys(capturedReq?.routeData ?? {})).toEqual(['context', '__codeBlocks']);

    const mw = dynamicInterceptorBegin({} as never);
    const originalJson = vi.fn();
    const res = { json: originalJson };
    const next = vi.fn();
    await mw(
      { method: 'GET', path: '/native', routeData: { preHooks: [], postHooks: [], handler: null } },
      res as never,
      next,
    );
    expect(res.json).toBe(originalJson);
    expect(next).toHaveBeenCalledOnce();
  });

  it('H7: RuntimeRegistryService short-circuits empty field permissions and DynamicReadAuthorizationService caches table index', async () => {
    const metadata = {
      tables: new Map([
        ['orders', { id: 1, name: 'orders', columns: [{ name: 'id' }, { name: 'total' }], relations: [] }],
      ]),
      tablesList: [{ id: 1, name: 'orders', columns: [{ name: 'id' }, { name: 'total' }], relations: [] }],
      relations: [],
    };
    const registry = new RuntimeRegistryService({ eventEmitter: new EventEmitter2() });
    registry.activateSnapshots([
      { identifier: CACHE_IDENTIFIERS.METADATA, version: 1, activatedAt: '', data: metadata },
      { identifier: CACHE_IDENTIFIERS.FIELD_PERMISSION, version: 1, activatedAt: '', data: new Map() },
    ]);
    const p1 = registry.getFieldPermissionPoliciesFor({ id: 1, roles: [{ id: 2 }] }, 'orders', 'read');
    const p2 = registry.getFieldPermissionPoliciesFor({ id: 2, roles: [{ id: 3 }] }, 'orders', 'read');
    expect(p1).toEqual([]);
    expect(p1).toBe(p2);

    const lookupSpy = vi.spyOn(registry, 'lookupTableByName');
    const authz = new DynamicReadAuthorizationService({ runtimeRegistryService: registry });
    const policyCache = new Map();
    await authz.assertQueryAllowed({
      tableName: 'orders',
      context: { $user: { id: 1, roles: [] }, $query: { filter: { total: { _gt: 0 } } } },
      enforceFieldPermission: true,
      policyCache,
    });
    await authz.stripDeniedFields({
      tableName: 'orders',
      fields: ['id', 'total'],
      deep: {},
      context: { $user: { id: 1, roles: [] }, $query: {} },
      enforceFieldPermission: true,
      policyCache,
    });
    expect(lookupSpy).toHaveBeenCalledOnce();
  });

  it('H8: DynamicMutationLifecycleService skips post-write SELECT when returning is false', async () => {
    expect(isMemoryLogEnabled()).toBe(false);
    const lifecycle = new DynamicMutationLifecycleService();
    const find = vi.fn();
    const runtime = {
      getIdField: () => 'id',
      find,
      reload: vi.fn().mockResolvedValue(undefined),
      emit: vi.fn(),
      preloadedExisting: { id: 10, name: 'old' },
    };
    const result = await lifecycle.update({
      runtime: runtime as never,
      routeRouter: { getStrategy: () => ({}) } as never,
      runtimeMetadataSchemaRouterService: {} as never,
      queryBuilderService: {
        update: vi.fn().mockResolvedValue(undefined),
        isMongoDb: () => false,
        getDatabaseType: () => 'postgres',
      } as never,
      schemaActivationService: {} as never,
      mutationPreparationService: {
        prepareUpdateBody: (d: Record<string, unknown>) => d,
        normalizeUpdate: (_t: string, d: Record<string, unknown>) => d,
      } as never,
      mutationAuthorizationService: {
        stripUnauthorizedDirectFields: async (_a: string, d: Record<string, unknown>) => d,
        assertMutationSafety: vi.fn(),
        runWithFieldPermissionCheck: (fn: () => unknown) => fn(),
        runWithMutationPolicy: (fn: () => unknown) => fn(),
      } as never,
      tableValidationService: {
        assertTableValid: vi.fn().mockResolvedValue(undefined),
      } as never,
      tableName: 'orders',
      tableMetadata: { name: 'orders', columns: [] },
      context: { $user: { id: 1, isRootAdmin: true } } as never,
      id: 10,
      data: { name: 'new' },
      returning: false,
    });
    expect(result).toEqual({ data: [{ id: 10 }] });
    expect(find).not.toHaveBeenCalled();
  });

  it('C5: RouteCacheService.hydrateRouteMainTable stores only scalar table fields', () => {
    DatabaseConfigService.overrideForTesting('postgres');
    const routeCache = Object.create(RouteCacheService.prototype) as {
      hydrateRouteMainTable: (r: Record<string, any>, m: Record<string, any>) => void;
    };
    const route: Record<string, any> = { id: 1, mainTable: { id: 5 } };
    routeCache.hydrateRouteMainTable(route, {
      tablesList: [
        {
          id: 5,
          name: 'orders',
          validateBody: false,
          columns: [{ name: 'id' }],
          relations: [{ propertyName: 'user' }],
        },
      ],
    });
    expect(route.mainTable).toEqual({
      id: 5,
      name: 'orders',
      validateBody: false,
    });
  });

  it('C6: GraphqlService defers schema and Yoga creation until first GraphQL request', async () => {
    const registry = new RuntimeRegistryService({ eventEmitter: new EventEmitter2() });
    registry.activateSnapshots([
      {
        identifier: CACHE_IDENTIFIERS.METADATA,
        version: 1,
        activatedAt: '',
        data: {
          tables: new Map([
            ['orders', { id: 1, name: 'orders', columns: [], relations: [] }],
          ]),
          tablesList: [{ id: 1, name: 'orders', columns: [], relations: [] }],
          relations: [],
        },
      },
      {
        identifier: CACHE_IDENTIFIERS.GRAPHQL,
        version: 1,
        activatedAt: '',
        data: new Map(),
      },
    ]);
    const gql = new GraphqlService({
      runtimeRegistryService: registry,
      dynamicResolver: {} as never,
      eventEmitter: new EventEmitter2(),
      envService: { isProd: true, get: () => '' } as never,
    });
    await gql.markSchemaDirty();
    expect(gql.getSchema()).toBeNull();
    expect(gql.getYogaApp()).toBeUndefined();

    const yoga = await gql.ensureYogaApp();
    expect(yoga).toBeDefined();
    expect(gql.getSchema()).not.toBeNull();
  });
});
