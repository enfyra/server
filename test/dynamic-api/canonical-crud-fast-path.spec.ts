import { EventEmitter } from 'node:events';
import { getIoAbortSignal } from '@enfyra/kernel';
import { describe, expect, it, vi } from 'vitest';
import {
  DEFAULT_REST_HANDLER_LOGIC,
  isCanonicalDefaultResponsePostHook,
  resolveCanonicalCrudOperation,
  resolveCanonicalPostHookMode,
} from '../../src/domain/bootstrap/utils/canonical-table-route.util';
import { HttpException, ValidationException } from '../../src/domain/exceptions';
import { DynamicService } from '../../src/modules/dynamic-api/services/dynamic.service';
import { compileScriptSource } from '../../src/shared/utils/script-code.util';

function createMockRes() {
  return Object.assign(new EventEmitter(), {
    statusCode: 200,
    headersSent: false,
    writableEnded: false,
    destroyed: false,
    setHeader: vi.fn(),
    getHeader: vi.fn(),
    status: vi.fn(function (this: any, code: number) {
      this.statusCode = code;
      return this;
    }),
    end: vi.fn(function (this: any) {
      this.headersSent = true;
      this.writableEnded = true;
      return this;
    }),
    json: vi.fn(function (this: any) {
      this.headersSent = true;
      this.writableEnded = true;
      return this;
    }),
  }) as any;
}

function createCanonicalRequest(
  op: 'find' | 'create' | 'update' | 'delete',
  repoOverrides: Record<string, any> = {},
  routeOverrides: Record<string, any> = {},
) {
  const res = routeOverrides.res ?? createMockRes();
  const mainRepo = {
    find: vi.fn(async () => ({ data: [{ id: 1 }], meta: { totalCount: 1 } })),
    create: vi.fn(async (input: any) => ({ id: 2, ...input.data })),
    update: vi.fn(async (input: any) => ({ id: input.id, ...input.data })),
    delete: vi.fn(async (input: any) => ({ deleted: true, id: input.id })),
    ...repoOverrides,
  };
  return Object.assign(new EventEmitter(), {
    method: op === 'find' ? 'GET' : op === 'create' ? 'POST' : op === 'update' ? 'PATCH' : 'DELETE',
    url: '/items',
    path: '/items',
    headers: {},
    routeData: {
      handler: compileScriptSource(
        DEFAULT_REST_HANDLER_LOGIC[
          op === 'find' ? 'GET' : op === 'create' ? 'POST' : op === 'update' ? 'PATCH' : 'DELETE'
        ],
        'typescript',
      )!,
      canonicalCrudOp: op,
      mainTable: { name: 'items' },
      preHooks: [],
      postHooks: [],
      routeMethodConfig: { timeout: 5000 },
      context: {
        $body: { title: 'Hello' },
        $params: { id: '42' },
        $query: {},
        $share: { $logs: [] },
        $repos: { main: mainRepo },
      },
      res,
      ...routeOverrides,
    },
  }) as any;
}

function createService() {
  const executorEngineService = {
    register: vi.fn(),
    runBatch: vi.fn(async () => ({ value: { fromExecutor: true }, shortCircuit: false })),
  };
  const loggingService = { error: vi.fn() };
  const dynamicCancellationService = { run: vi.fn(async () => {}) };
  const service = new DynamicService({
    executorEngineService,
    loggingService,
    dynamicCancellationService,
  } as any);
  return { service, executorEngineService, loggingService, dynamicCancellationService };
}

describe('canonical CRUD fast-path', () => {
  it('matches compiled JS and TS outputs for all four canonical handlers', () => {
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.GET, 'javascript'))).toBe('find');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.GET, 'typescript'))).toBe('find');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.POST, 'javascript'))).toBe('create');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.POST, 'typescript'))).toBe('create');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.PATCH, 'javascript'))).toBe('update');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.PATCH, 'typescript'))).toBe('update');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.DELETE, 'javascript'))).toBe('delete');
    expect(resolveCanonicalCrudOperation(compileScriptSource(DEFAULT_REST_HANDLER_LOGIC.DELETE, 'typescript'))).toBe('delete');
    expect(
      resolveCanonicalCrudOperation('return await $ctx.$repos.main.find();\n/*@enfyra:src:0123456789ab*/'),
    ).toBe('find');
  });

  it('rejects non-canonical code, comments, extra statements, and modified args', () => {
    expect(resolveCanonicalCrudOperation('')).toBeNull();
    expect(resolveCanonicalCrudOperation(null)).toBeNull();
    expect(resolveCanonicalCrudOperation('/* custom */ return await $ctx.$repos.main.find();')).toBeNull();
    expect(resolveCanonicalCrudOperation('return await $ctx.$repos.main.find({ limit: 5 });')).toBeNull();
    expect(resolveCanonicalCrudOperation('return await $ctx.$repos.secure.main.find();')).toBeNull();
    expect(resolveCanonicalCrudOperation('const x = 1; return await $ctx.$repos.main.find();')).toBeNull();
    expect(resolveCanonicalCrudOperation('return await $ctx.$repos.main.create({ data: { a: 1 } });')).toBeNull();
    expect(resolveCanonicalCrudOperation('return await $ctx.$repos.main.update({ id: 1, data: $ctx.$body });')).toBeNull();
    expect(resolveCanonicalCrudOperation('return await $ctx.$repos.main.delete({ id: 1 });')).toBeNull();
  });

  it('executes find, create, update, and delete directly without calling runBatch', async () => {
    const { service, executorEngineService } = createService();

    const findReq = createCanonicalRequest('find');
    await expect(service.runHandler(findReq)).resolves.toEqual({ data: [{ id: 1 }], meta: { totalCount: 1 } });
    expect(findReq.routeData.context.$repos.main.find).toHaveBeenCalledTimes(1);

    const createReq = createCanonicalRequest('create');
    await expect(service.runHandler(createReq)).resolves.toEqual({ id: 2, title: 'Hello' });
    expect(createReq.routeData.context.$repos.main.create).toHaveBeenCalledWith({ data: { title: 'Hello' } });

    const updateReq = createCanonicalRequest('update');
    await expect(service.runHandler(updateReq)).resolves.toEqual({ id: '42', title: 'Hello' });
    expect(updateReq.routeData.context.$repos.main.update).toHaveBeenCalledWith({ id: '42', data: { title: 'Hello' } });

    const deleteReq = createCanonicalRequest('delete');
    await expect(service.runHandler(deleteReq)).resolves.toEqual({ deleted: true, id: '42' });
    expect(deleteReq.routeData.context.$repos.main.delete).toHaveBeenCalledWith({ id: '42' });

    expect(executorEngineService.runBatch).not.toHaveBeenCalled();
  });

  it('propagates CustomException and HttpException unchanged', async () => {
    const { service, executorEngineService } = createService();
    const validationErr = new ValidationException('bad payload', { field: 'title' });
    const req1 = createCanonicalRequest('create', {
      create: vi.fn(async () => {
        throw validationErr;
      }),
    });
    await expect(service.runHandler(req1)).rejects.toBe(validationErr);

    const httpErr = new HttpException('forbidden', 403);
    const req2 = createCanonicalRequest('find', {
      find: vi.fn(async () => {
        throw httpErr;
      }),
    });
    await expect(service.runHandler(req2)).rejects.toBe(httpErr);
    expect(executorEngineService.runBatch).not.toHaveBeenCalled();
  });

  it('propagates AbortSignal and enforces route timeout', async () => {
    const { service, dynamicCancellationService } = createService();
    let seenSignal: AbortSignal | undefined;
    const reqOk = createCanonicalRequest('find', {
      find: vi.fn(async () => {
        seenSignal = getIoAbortSignal();
        return { ok: true };
      }),
    });
    await expect(service.runHandler(reqOk)).resolves.toEqual({ ok: true });
    expect(seenSignal).toBeDefined();
    expect(seenSignal?.aborted).toBe(false);

    const resTimeout = createMockRes();
    let timeoutSignal: AbortSignal | undefined;
    const reqTimeout = createCanonicalRequest(
      'find',
      {
        find: vi.fn(async () => {
          timeoutSignal = getIoAbortSignal();
          await new Promise((resolve) => setTimeout(resolve, 250));
          return { late: true };
        }),
      },
      { res: resTimeout, routeMethodConfig: { timeout: 30 } },
    );
    await expect(service.runHandler(reqTimeout)).resolves.toBeUndefined();
    expect(timeoutSignal?.aborted).toBe(true);
    expect(dynamicCancellationService.run).toHaveBeenCalledTimes(1);
    expect(resTimeout.statusCode).toBe(504);
  });

  it('aborts cleanly on client disconnect without throwing', async () => {
    const { service, dynamicCancellationService } = createService();
    const res = createMockRes();
    let disconnectSignal: AbortSignal | undefined;
    const req = createCanonicalRequest(
      'find',
      {
        find: vi.fn(async () => {
          disconnectSignal = getIoAbortSignal();
          await new Promise((resolve) => setTimeout(resolve, 200));
          return { late: true };
        }),
      },
      { res },
    );
    const pending = service.runHandler(req);
    setTimeout(() => {
      res.destroyed = true;
      res.emit('close');
    }, 20);
    await expect(pending).resolves.toBeUndefined();
    expect(disconnectSignal?.aborted).toBe(true);
    expect(dynamicCancellationService.run).toHaveBeenCalledTimes(1);
  });

  it('falls back to runBatch when preHooks, postHooks, or custom handler exist', async () => {
    const { service, executorEngineService } = createService();

    const withPre = createCanonicalRequest('find', {}, { preHooks: [{ id: 1, code: '$ctx.$share.x = 1;' }] });
    await expect(service.runHandler(withPre)).resolves.toEqual({ fromExecutor: true });

    const withPost = createCanonicalRequest('find', {}, { postHooks: [{ id: 2, code: '$ctx.$share.y = 2;' }] });
    await expect(service.runHandler(withPost)).resolves.toEqual({ fromExecutor: true });

    const custom = createCanonicalRequest('find', {}, { canonicalCrudOp: null });
    await expect(service.runHandler(custom)).resolves.toEqual({ fromExecutor: true });

    expect(executorEngineService.runBatch).toHaveBeenCalledTimes(3);
  });

  it('matches only the exact default-response global post-hook', () => {
    const defaultHookSrc = "@DATA = { statusCode: @STATUS, ...@DATA, message: 'Success'}";
    const jsCompiled = compileScriptSource(defaultHookSrc, 'javascript');
    const tsCompiled = compileScriptSource(defaultHookSrc, 'typescript');
    expect(isCanonicalDefaultResponsePostHook(jsCompiled)).toBe(true);
    expect(isCanonicalDefaultResponsePostHook(tsCompiled)).toBe(true);
    expect(
      isCanonicalDefaultResponsePostHook('$ctx.$data = { statusCode: $ctx.$statusCode, ...$ctx.$data, message: "Success" };\n/*@enfyra:src:0123456789ab*/'),
    ).toBe(true);

    expect(isCanonicalDefaultResponsePostHook('')).toBe(false);
    expect(isCanonicalDefaultResponsePostHook(null)).toBe(false);
    expect(isCanonicalDefaultResponsePostHook("$ctx.$data = { statusCode: $ctx.$statusCode, ...$ctx.$data, message: 'OK' }")).toBe(false);
    expect(isCanonicalDefaultResponsePostHook("/* note */ $ctx.$data = { statusCode: $ctx.$statusCode, ...$ctx.$data, message: 'Success' }")).toBe(false);
    expect(isCanonicalDefaultResponsePostHook("$ctx.$data = { statusCode: $ctx.$statusCode, ...$ctx.$data, message: 'Success', extra: 1 }")).toBe(false);

    expect(resolveCanonicalPostHookMode([])).toBe('none');
    expect(resolveCanonicalPostHookMode([{ code: '' }])).toBe('none');
    expect(resolveCanonicalPostHookMode([{ code: tsCompiled }])).toBe('default_response');
    expect(resolveCanonicalPostHookMode([{ code: tsCompiled }, { code: '$ctx.$share.x = 1;' }])).toBeNull();
    expect(resolveCanonicalPostHookMode([{ code: '$ctx.$share.x = 1;' }])).toBeNull();
  });

  it('wraps canonical CRUD responses for the default-response post-hook without calling runBatch', async () => {
    const { service, executorEngineService } = createService();
    const defaultPostHook = {
      id: 1,
      code: "$ctx.$data = { statusCode: $ctx.$statusCode, ...$ctx.$data, message: 'Success'}",
    };

    const req = createCanonicalRequest(
      'find',
      {},
      { postHooks: [defaultPostHook], canonicalPostHookMode: 'default_response' },
    );
    await expect(service.runHandler(req)).resolves.toEqual({
      statusCode: 200,
      data: [{ id: 1 }],
      meta: { totalCount: 1 },
      message: 'Success',
    });
    expect(req.routeData.__postHooksExecuted).toBe(true);
    expect(executorEngineService.runBatch).not.toHaveBeenCalled();

    const err = new HttpException('forbidden', 403);
    const errReq = createCanonicalRequest(
      'find',
      {
        find: vi.fn(async () => {
          throw err;
        }),
      },
      { postHooks: [defaultPostHook], canonicalPostHookMode: 'default_response' },
    );
    await expect(service.runHandler(errReq)).rejects.toBe(err);
    expect(executorEngineService.runBatch).not.toHaveBeenCalled();

    const twoHooksReq = createCanonicalRequest(
      'find',
      {},
      {
        postHooks: [defaultPostHook, { id: 2, code: '$ctx.$share.y = 1;' }],
        canonicalPostHookMode: 'default_response',
      },
    );
    await expect(service.runHandler(twoHooksReq)).resolves.toEqual({ fromExecutor: true });
    expect(executorEngineService.runBatch).toHaveBeenCalledTimes(1);
  });
});
