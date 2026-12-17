import { EventEmitter } from 'node:events';
import { asValue, createContainer } from 'awilix';
import { afterAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { RuntimeScriptExecutorService } from '../../src/engines/cache/services/runtime-script-executor.service';
import { dynamicInterceptorBegin } from '../../src/http/middlewares/dynamic-interceptor.middleware';
import { DynamicService } from '../../src/modules/dynamic-api/services/dynamic.service';
import {
  acknowledgeRuntimeLog,
  peekRuntimeLogs,
} from '../../src/shared/runtime-log-buffer';
import { kernelExecutorRegisters } from '../../src/wiring/registers/kernel-executor';
import { emptySharedHelperRegistry } from '../helpers/shared-helper-registry';

function clearRuntimeLogs(): void {
  for (const item of peekRuntimeLogs(3000)) {
    acknowledgeRuntimeLog(item.record.eventId);
  }
}

function createMockResponse() {
  const res: any = new EventEmitter();
  res.statusCode = 200;
  res.headersSent = false;
  res.writableEnded = false;
  res.json = vi.fn((body: any) => body);
  res.setHeader = vi.fn();
  res.status = vi.fn((code: number) => {
    res.statusCode = code;
    return res;
  });
  res.end = vi.fn(() => {
    res.headersSent = true;
    res.writableEnded = true;
  });
  return res;
}

describe('runtime user log deduplication and attribution', () => {
  const container = createContainer();
  container.register({
    enfyraKernel: kernelExecutorRegisters.enfyraKernel,
    kernelExecutorEngineService:
      kernelExecutorRegisters.kernelExecutorEngineService,
    knexService: asValue({}),
    mongoService: asValue({}),
    databaseConfigService: asValue({
      getDbType: () => 'postgres',
      isMongoDb: () => false,
    }),
    runtimeMetricsCollectorService: asValue({}),
    lazyRef: asValue({}),
    runtimeRegistryService: asValue({
      ...emptySharedHelperRegistry(),
      getPackages: () => [],
    }),
    packageCdnLoaderService: asValue({ getPackageSources: () => [] }),
  });

  const kernel = container.resolve<any>('enfyraKernel');
  const kernelExecutorEngineService = container.resolve<any>(
    'kernelExecutorEngineService',
  );
  const executor = new RuntimeScriptExecutorService({
    runtimeRegistryService: emptySharedHelperRegistry(),
    kernelExecutorEngineService,
  });
  const dynamicService = new DynamicService({
    executorEngineService: executor,
    loggingService: { error: vi.fn() } as any,
    dynamicCancellationService: { async run() {} } as any,
  });

  beforeEach(() => {
    clearRuntimeLogs();
  });

  afterAll(async () => {
    clearRuntimeLogs();
    await kernel.onDestroy();
  });

  it('persists exactly one handler-attributed user log row on dynamic route success', async () => {
    const res = createMockResponse();
    const req: any = Object.assign(new EventEmitter(), {
      headers: {},
      method: 'POST',
      url: '/v1/chat/completions',
      user: { id: '1' },
      correlationId: 'corr-route-ok',
      routeData: {
        route: { path: '/v1/*' },
        path: '/v1/chat/completions',
        params: {},
        res,
        routeMethodConfig: { available: true, timeout: 5000 },
        preHooks: [
          { id: 91, code: 'return;', sourceCode: 'return;', scriptLanguage: 'javascript' },
        ],
        handler: '$ctx.$logs("route-ok"); return { ok: true };',
        handlerRecord: {
          id: 541,
          sourceCode: '$ctx.$logs("route-ok"); return { ok: true };',
          scriptLanguage: 'javascript',
        },
        postHooks: [],
        context: {
          $body: {},
          $query: {},
          $params: {},
          $share: { $logs: [] },
          $api: { request: { correlationId: 'corr-route-ok' } },
        },
      },
    });
    res.req = req;

    const result = await dynamicService.runHandler(req);
    expect(result).toEqual({ ok: true });

    const userLogs = peekRuntimeLogs().filter(
      (item) => item.table === 'enfyra_user_log',
    );
    expect(userLogs).toHaveLength(1);
    expect(userLogs[0].record).toMatchObject({
      correlationId: 'corr-route-ok',
      sourceKind: 'handler',
      sourceId: '541',
      statusCode: 200,
      entries: ['route-ok'],
    });
  });

  it('persists exactly one handler-attributed user log row when dynamic route throws 400', async () => {
    const res = createMockResponse();
    const req: any = Object.assign(new EventEmitter(), {
      headers: {},
      method: 'POST',
      url: '/v1/chat/completions',
      user: { id: '1' },
      correlationId: 'corr-route-400',
      routeData: {
        route: { path: '/v1/*' },
        path: '/v1/chat/completions',
        params: {},
        res,
        routeMethodConfig: { available: true, timeout: 5000 },
        preHooks: [
          { id: 91, code: 'return;', sourceCode: 'return;', scriptLanguage: 'javascript' },
        ],
        handler: '$ctx.$logs("route-400"); $ctx.$throw.http(400, "bad input");',
        handlerRecord: {
          id: 541,
          sourceCode: '$ctx.$logs("route-400"); $ctx.$throw.http(400, "bad input");',
          scriptLanguage: 'javascript',
        },
        postHooks: [],
        context: {
          $body: {},
          $query: {},
          $params: {},
          $share: { $logs: [] },
          $api: { request: { correlationId: 'corr-route-400' } },
        },
      },
    });
    res.req = req;

    await expect(dynamicService.runHandler(req)).rejects.toMatchObject({
      statusCode: 400,
    });

    const userLogs = peekRuntimeLogs().filter(
      (item) => item.table === 'enfyra_user_log',
    );
    expect(userLogs).toHaveLength(1);
    expect(userLogs[0].record).toMatchObject({
      correlationId: 'corr-route-400',
      sourceKind: 'handler',
      sourceId: '541',
      statusCode: 400,
      entries: ['route-400'],
    });
  });

  it('persists exactly one preHook-attributed user log row when native preHook throws 400', async () => {
    const res = createMockResponse();
    const req: any = Object.assign(new EventEmitter(), {
      headers: {},
      method: 'POST',
      path: '/gateway/v1/chat/completions',
      originalUrl: '/gateway/v1/chat/completions',
      correlationId: 'corr-prehook-400',
      routeData: {
        route: { path: '/gateway/v1/*' },
        routeMethodConfig: { available: true, timeout: 5000 },
        preHooks: [
          {
            id: 91,
            code: '$ctx.$logs("prehook-400"); $ctx.$throw.http(400, "Unsupported model");',
            sourceCode: '$ctx.$logs("prehook-400"); $ctx.$throw.http(400, "Unsupported model");',
            scriptLanguage: 'javascript',
          },
        ],
        postHooks: [],
        context: {
          $body: {},
          $query: {},
          $params: {},
          $share: { $logs: [] },
          $api: { request: { correlationId: 'corr-prehook-400' } },
        },
      },
    });
    res.req = req;
    const next = vi.fn();

    await dynamicInterceptorBegin(executor)(req, res, next);
    expect(next).toHaveBeenCalledWith(
      expect.objectContaining({ statusCode: 400 }),
    );

    const userLogs = peekRuntimeLogs().filter(
      (item) => item.table === 'enfyra_user_log',
    );
    expect(userLogs).toHaveLength(1);
    expect(userLogs[0].record).toMatchObject({
      correlationId: 'corr-prehook-400',
      sourceKind: 'preHook',
      sourceId: '91',
      statusCode: 400,
      entries: ['prehook-400'],
    });
  });

  it('persists exactly one preHook-attributed user log row when native route replies 400 after preHook logs', async () => {
    const res = createMockResponse();
    const originalJson = res.json;
    const req: any = Object.assign(new EventEmitter(), {
      headers: {},
      method: 'POST',
      path: '/gateway/v1/chat/completions',
      originalUrl: '/gateway/v1/chat/completions',
      correlationId: 'corr-native-400',
      routeData: {
        route: { path: '/gateway/v1/*' },
        routeMethodConfig: { available: true, timeout: 5000 },
        preHooks: [
          {
            id: 91,
            code: '$ctx.$logs("prehook-ok"); return;',
            sourceCode: '$ctx.$logs("prehook-ok"); return;',
            scriptLanguage: 'javascript',
          },
        ],
        postHooks: [],
        context: {
          $body: {},
          $query: {},
          $params: {},
          $share: { $logs: [] },
          $api: { request: { correlationId: 'corr-native-400' } },
        },
      },
    });
    res.req = req;
    const next = vi.fn();

    await dynamicInterceptorBegin(executor)(req, res, next);
    expect(next).toHaveBeenCalledWith();

    res.statusCode = 400;
    res.json({ success: false, statusCode: 400 });
    expect(originalJson).toHaveBeenCalledWith(
      expect.objectContaining({
        success: false,
        statusCode: 400,
        logs: ['prehook-ok'],
      }),
    );

    const userLogs = peekRuntimeLogs().filter(
      (item) => item.table === 'enfyra_user_log',
    );
    expect(userLogs).toHaveLength(1);
    expect(userLogs[0].record).toMatchObject({
      correlationId: 'corr-native-400',
      sourceKind: 'preHook',
      sourceId: '91',
      statusCode: 200,
      entries: ['prehook-ok'],
    });
  });
});
