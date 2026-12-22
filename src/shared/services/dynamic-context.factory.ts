import { recordUserLog } from '../runtime-log-buffer';
import { recordDynamicDeliveryStage } from '../../modules/dynamic-api/utils/dynamic-delivery-diagnostics.util';
import * as jwt from 'jsonwebtoken';
import { getIoAbortSignal } from '@enfyra/kernel';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import type { DynamicRequestContext, TDynamicContext } from '../types/dynamic-context.types';
import type { ApiTokenService, BcryptService } from '../../domain/auth';
import type { RedisCacheService } from '../../engines/cache';
import { createCryptoHelper, createFetchHelper } from '../helpers';
import type { UploadFileHelper } from '../helpers/upload-file.helper';
import { autoSlug } from '../utils/auto-slug.helper';
import { ScriptErrorFactory } from '../utils/script-error-factory';
import { bindDynamicTransactionEffects, runWithDeferredDynamicTransactionEffects } from '../utils/dynamic-transaction-effects.util';
import { runWithDynamicTransactionScope } from '../utils/dynamic-transaction-scope.util';
import type { DynamicTransactionScopeRunner } from '../types/dynamic-transaction.types';
import type { EnvService } from './env.service';
import type { DatabaseConfigService } from './database-config.service';
import type { KnexService } from '../../engines/knex/knex.service';
import type { MongoService } from '../../engines/mongo/services/mongo.service';
import {
  SocketEmitCapture,
  type WebsocketContextFactory,
} from '../../modules/websocket';

type JwtExpiresIn = NonNullable<jwt.SignOptions['expiresIn']>;

type DynamicContextOptions = {
  body?: any;
  data?: any;
  debug?: any;
  helpers?: TDynamicContext['$helpers'];
  cache?: TDynamicContext['$cache'];
  params?: any;
  query?: any;
  user?: any;
  repos?: TDynamicContext['$repos'];
  req?: TDynamicContext['$req'];
  share?: TDynamicContext['$share'];
  socket?: TDynamicContext['$socket'];
  storage?: TDynamicContext['$storage'];
  apiRequest?: NonNullable<TDynamicContext['$api']>['request'];
  uploadedFile?: TDynamicContext['$uploadedFile'];
};

const ENV_EXPOSE_DENY_KEYS = new Set([
  'DB_URI',
  'DB_REPLICA_URIS',
  'REDIS_URI',
  'REDIS_PASSWORD',
  'SECRET_KEY',
  'ENFYRA_CLIENT_CONTEXT_SECRET',
  'ADMIN_PASSWORD',
]);

const SHARED_THROW_HANDLERS = Object.freeze(
  ScriptErrorFactory.createThrowHandlers(),
);
const SHARED_CRYPTO_HELPER = Object.freeze(createCryptoHelper());
const SHARED_SLEEP = async (ms: number): Promise<void> => {
  const signal = getIoAbortSignal();
  if (signal?.aborted) throw new Error('Operation aborted');
  try {
    await sleep(
      Math.max(0, Math.min(Number(ms) || 0, 30000)),
      undefined,
      signal ? { signal } : undefined,
    );
  } catch (error: any) {
    if (error?.name === 'AbortError') throw new Error('Operation aborted');
    throw error;
  }
};

export class DynamicContextFactory {
  private readonly bcryptService: BcryptService;
  private readonly apiTokenService: ApiTokenService;
  private readonly userCacheService: RedisCacheService;
  private readonly envService: EnvService;
  private readonly databaseConfigService: DatabaseConfigService;
  private readonly knexService: KnexService;
  private readonly mongoService: MongoService;
  private readonly websocketContextFactory: WebsocketContextFactory;
  private readonly uploadFileHelper?: UploadFileHelper;
  private readonly bcryptHelper: NonNullable<
    NonNullable<TDynamicContext['$helpers']>['$bcrypt']
  >;
  private readonly patHelper: NonNullable<
    NonNullable<TDynamicContext['$helpers']>['$pat']
  >;
  private readonly signJwt: (payload: any, exp: string) => string;
  private defaultCacheFacade?: TDynamicContext['$cache'];
  private globalSocketProxy?: TDynamicContext['$socket'];

  constructor(deps: {
    bcryptService: BcryptService;
    apiTokenService: ApiTokenService;
    userCacheService: RedisCacheService;
    envService: EnvService;
    databaseConfigService: DatabaseConfigService;
    knexService: KnexService;
    mongoService: MongoService;
    websocketContextFactory: WebsocketContextFactory;
    uploadFileHelper?: UploadFileHelper;
  }) {
    this.bcryptService = deps.bcryptService;
    this.apiTokenService = deps.apiTokenService;
    this.userCacheService = deps.userCacheService;
    this.envService = deps.envService;
    this.databaseConfigService = deps.databaseConfigService;
    this.knexService = deps.knexService;
    this.mongoService = deps.mongoService;
    this.websocketContextFactory = deps.websocketContextFactory;
    if (deps.uploadFileHelper !== undefined) {
      this.uploadFileHelper = deps.uploadFileHelper;
    }
    this.bcryptHelper = Object.freeze({
      hash: async (plain: string) => await this.bcryptService.hash(plain),
      compare: async (p: string, h: string) =>
        await this.bcryptService.compare(p, h),
    });
    this.patHelper = Object.freeze({
      create: async (input: any) =>
        await this.apiTokenService.createForUser(input),
      verify: async (token: string) =>
        await this.apiTokenService.verifyForScript(token),
    });
    this.signJwt = (payload: any, exp: string) =>
      jwt.sign(payload, this.envService.get('SECRET_KEY'), {
        expiresIn: exp as JwtExpiresIn,
      });
  }

  private getGlobalSocketProxy(): TDynamicContext['$socket'] {
    return (this.globalSocketProxy ??=
      this.websocketContextFactory.createGlobalProxy());
  }

  createBase(options: DynamicContextOptions = {}): TDynamicContext {
    const cache = options.cache
      ? this.createCacheFacade(options.cache)
      : (this.defaultCacheFacade ??= this.createCacheFacade(
          this.userCacheService,
        ));
    const ctx: TDynamicContext = {
      $body: options.body ?? {},
      $data: options.data,
      $debug: options.debug,
      $throw: SHARED_THROW_HANDLERS,
      $helpers: this.createHelpers(options.helpers),
      $cache: cache,
      $transaction: undefined as never,
      $streams: undefined as never,
      $params: options.params ?? {},
      $query: options.query ?? {},
      $env: this.createEnvSnapshot(),
      $user: options.user ?? null,
      $repos: options.repos ?? {},
      ...(options.req !== undefined ? { $req: options.req } : {}),
      $share: options.share ?? { $logs: [] },
      ...(options.socket !== undefined ? { $socket: options.socket } : {}),
      ...(options.storage !== undefined ? { $storage: options.storage } : {}),
      ...(options.apiRequest ? { $api: { request: options.apiRequest } } : {}),
      ...(options.uploadedFile !== undefined
        ? { $uploadedFile: options.uploadedFile }
        : {}),
    };

    if (options.storage === undefined && this.uploadFileHelper) {
      const helper = this.uploadFileHelper;
      Object.defineProperty(ctx, '$storage', {
        configurable: true,
        enumerable: true,
        get() {
          const value = helper.createStorageHelper(ctx);
          Object.defineProperty(ctx, '$storage', {
            value,
            configurable: true,
            enumerable: true,
            writable: true,
          });
          return value;
        },
        set(value) {
          Object.defineProperty(ctx, '$storage', {
            value,
            configurable: true,
            enumerable: true,
            writable: true,
          });
        },
      });
    }

    ctx.$transaction = this.createTransactionFacade(ctx);

    ctx.$logs = (...args: any[]) => {
      if (!ctx.$share) ctx.$share = { $logs: [] };
      if (!ctx.$share.$logs) ctx.$share.$logs = [];
      ctx.$share.$logs.push(...args);
      recordUserLog(args, {
        component: 'Script',
        correlationId: ctx.$api?.request?.correlationId,
        sourceKind: 'host',
      });
    };

    return ctx;
  }

  private createTransactionFacade(
    ctx: TDynamicContext,
  ): TDynamicContext['$transaction'] {
    let active = false;
    let activeSqlTrx: any = null;
    let savepointSeq = 0;
    return {
      run: async <T>(callback: () => Promise<T>): Promise<T> => {
        if (typeof callback !== 'function') {
          throw new Error('$transaction.run requires a callback');
        }
        if (active) {
          if (
            activeSqlTrx &&
            typeof activeSqlTrx.raw === 'function' &&
            !this.databaseConfigService.isMongoDb()
          ) {
            const sp = `enfyra_sp_${++savepointSeq}`;
            await activeSqlTrx.raw(`SAVEPOINT ${sp}`);
            try {
              const innerResult = await callback();
              await activeSqlTrx.raw(`RELEASE SAVEPOINT ${sp}`);
              return innerResult;
            } catch (error) {
              await activeSqlTrx.raw(`ROLLBACK TO SAVEPOINT ${sp}`).catch(() => undefined);
              throw error;
            }
          }
          return await callback();
        }

        active = true;
        try {
          let runInTransaction: DynamicTransactionScopeRunner = (work) => work();
          return await runWithDeferredDynamicTransactionEffects(
            ctx,
            () => this.runWithTransactionRepos(ctx, callback, runInTransaction),
            async (attempt) => {
              if (this.databaseConfigService.isMongoDb()) {
                const result = await this.mongoService.runInSaga((scope) => {
                  runInTransaction = (work) => this.mongoService.runWithTransactionScope(scope, work);
                  return attempt();
                });
                return result.data as T;
              }

              return await this.knexService.transaction((trx) => {
                activeSqlTrx = trx;
                runInTransaction = (work) => this.knexService.runWithTransaction(trx, work);
                return attempt().finally(() => {
                  activeSqlTrx = null;
                });
              });
            },
          );
        } finally {
          active = false;
          activeSqlTrx = null;
        }
      },
    };
  }

  private async runWithTransactionRepos<T>(
    ctx: TDynamicContext,
    callback: () => Promise<T>,
    runInTransaction: <R>(work: () => Promise<R>) => Promise<R>,
  ): Promise<T> {
    const originalRepos = ctx.$repos;
    const originalStorage = ctx.$storage;
    const runWithEffects = bindDynamicTransactionEffects(ctx);
    let isAborted = false;
    const createAbortedProxy = (): any =>
      new Proxy(
        () => {
          throw new Error('Operation aborted');
        },
        {
          get: (_target, prop) => {
            if (prop === 'then' || typeof prop === 'symbol') return undefined;
            return createAbortedProxy();
          },
          apply: () => {
            throw new Error('Operation aborted');
          },
        },
      );
    const wrapped = new WeakMap<object, object>();
    const wrap = (target: any): any => {
      if (
        !target ||
        (typeof target !== 'object' && typeof target !== 'function')
      ) {
        return target;
      }
      const existing = wrapped.get(target);
      if (existing) return existing;
      const proxy = new Proxy(target, {
        get: (value, property, receiver) => {
          const member = Reflect.get(value, property, receiver);
          if (typeof member === 'function') {
            return (...args: any[]) => {
              if (isAborted) throw new Error('Operation aborted');
              return runInTransaction(() =>
                runWithDynamicTransactionScope(ctx, () =>
                  runWithEffects(() => member.apply(value, args)),
                ),
              );
            };
          }
          return wrap(member);
        },
      });
      wrapped.set(target, proxy);
      return proxy;
    };

    let activeRepos = wrap(originalRepos);
    let activeStorage =
      originalStorage !== undefined ? wrap(originalStorage) : undefined;
    ctx.$repos = activeRepos;
    if (originalStorage !== undefined) ctx.$storage = activeStorage;

    let callbackPromise: Promise<T> | undefined;
    const restore = () => {
      if (ctx.$repos === activeRepos) ctx.$repos = originalRepos;
      if (originalStorage === undefined) {
        if (ctx.$storage === activeStorage) delete ctx.$storage;
      } else if (ctx.$storage === activeStorage) {
        ctx.$storage = originalStorage;
      }
    };
    try {
      if (getIoAbortSignal()?.aborted) {
        isAborted = true;
        throw new Error('Operation aborted');
      }
      callbackPromise = Promise.resolve().then(callback);
      return await this.runWithAbort(callbackPromise, () => {
        isAborted = true;
      });
    } finally {
      if (isAborted && callbackPromise) {
        activeRepos = createAbortedProxy();
        ctx.$repos = activeRepos;
        if (originalStorage !== undefined) {
          activeStorage = createAbortedProxy();
          ctx.$storage = activeStorage;
        }
        callbackPromise.catch(() => undefined);
        void callbackPromise.then(restore, restore);
      } else {
        restore();
      }
    }
  }

  private async runWithAbort<T>(
    callbackPromise: Promise<T>,
    onAborted?: () => void,
  ): Promise<T> {
    const signal = getIoAbortSignal();
    if (!signal) return await callbackPromise;
    if (signal.aborted) {
      onAborted?.();
      throw new Error('Operation aborted');
    }

    return await new Promise<T>((resolve, reject) => {
      const onAbort = () => {
        onAborted?.();
        cleanup();
        reject(new Error('Operation aborted'));
      };
      const cleanup = () => signal.removeEventListener('abort', onAbort);

      signal.addEventListener('abort', onAbort, { once: true });
      callbackPromise.then(
        (value) => {
          cleanup();
          resolve(value);
        },
        (error) => {
          cleanup();
          reject(error);
        },
      );
    });
  }

  private cachedEnvSnapshot: NonNullable<TDynamicContext['$env']> | null = null;
  private cachedEnvSource: NodeJS.ProcessEnv | null = null;

  private createEnvSnapshot(): NonNullable<TDynamicContext['$env']> {
    if (
      process.env.NODE_ENV === 'production' &&
      this.cachedEnvSnapshot &&
      this.cachedEnvSource === process.env
    ) {
      return this.cachedEnvSnapshot;
    }
    const out: NonNullable<TDynamicContext['$env']> = {};
    for (const key of Object.keys(process.env)) {
      if (ENV_EXPOSE_DENY_KEYS.has(key)) continue;
      out[key] = process.env[key];
    }
    if (process.env.NODE_ENV === 'production') {
      this.cachedEnvSource = process.env;
      this.cachedEnvSnapshot = Object.freeze(out);
      return this.cachedEnvSnapshot;
    }
    return out;
  }

  private createHelpers(
    helpers?: TDynamicContext['$helpers'],
  ): TDynamicContext['$helpers'] {
    return {
      $bcrypt: this.bcryptHelper,
      autoSlug,
      $fetch: createFetchHelper(),
      $sleep: SHARED_SLEEP,
      $crypto: SHARED_CRYPTO_HELPER,
      $pat: this.patHelper,
      ...(helpers ?? {}),
    };
  }

  private createCacheFacade(
    cache: NonNullable<TDynamicContext['$cache']>,
  ): TDynamicContext['$cache'] {
    const { acquire, release, get, set, exists, deleteKey, setNoExpire } = cache;
    const facade: TDynamicContext['$cache'] = {};
    if (acquire) {
      facade.acquire = (key, value, ttlMs) => acquire.call(cache, key, value, ttlMs);
    }
    if (release) {
      facade.release = (key, value) => release.call(cache, key, value);
    }
    if (get) facade.get = (key) => get.call(cache, key);
    if (set) {
      facade.set = (key, value, ttlMs) => set.call(cache, key, value, ttlMs);
    }
    if (exists) facade.exists = (key, value) => exists.call(cache, key, value);
    if (deleteKey) facade.deleteKey = (key) => deleteKey.call(cache, key);
    if (setNoExpire) {
      facade.setNoExpire = (key, value) => setNoExpire.call(cache, key, value);
    }
    return facade;
  }

  createHttp(
    req: any,
    options: { params: any; realClientIP: string; includeRawBody?: boolean },
  ) {
    const correlationId =
      req._correlationId ||
      (req.headers['x-correlation-id'] as string) ||
      this.generateCorrelationId();
    req._correlationId = correlationId;
    const includeRawBody = options.includeRawBody !== false;
    const reqSnapshot: Record<string, any> = {
      method: req.method,
      url: req.url,
      headers: req.headers,
      query: req.query,
      params: req.params,
      ip: options.realClientIP,
      hostname: req.hostname,
      protocol: req.protocol,
      path: req.path,
      originalUrl: req.originalUrl,
    };
    if (includeRawBody) {
      reqSnapshot.rawBody = req.rawBody;
    }
    return this.createBase({
      body: req.routeData?.context?.$body || req.body || {},
      debug: req._debug || undefined,
      helpers: {
        $delivery: (stage, fields) =>
          recordDynamicDeliveryStage(req, stage, fields),
        $jwt: this.signJwt,
      },
      params: options.params ?? {},
      query: req.query ?? {},
      user: req.user ?? null,
      req: reqSnapshot,
      socket: this.getGlobalSocketProxy(),
      apiRequest: {
        method: req.method,
        url: req.url,
        timestamp: new Date().toISOString(),
        executionId: randomUUID(),
        deliveryDiagnostics: true,
        correlationId,
        userAgent: req.headers['user-agent'],
        ip: options.realClientIP,
      },
    });
  }

  createGraphql(options: {
    request?: DynamicRequestContext;
    user?: any;
    body?: any;
    params?: any;
    query?: any;
    args?: any;
  }) {
    const ctx = this.createBase({
      body: options.body || {},
      params: options.params || {},
      query: options.query || {},
      user: options.user ?? null,
      req: options.request,
      helpers: {
        $jwt: this.signJwt,
        jwt: this.signJwt,
      },
      socket: this.getGlobalSocketProxy(),
    });
    ctx.$args = options.args || {};
    return ctx;
  }

  createFlow(options: {
    payload?: any;
    user?: any;
    socket?: TDynamicContext['$socket'];
    share?: TDynamicContext['$share'];
  }) {
    return this.createBase({
      body: options.payload || {},
      user: options.user ?? null,
      ...(options.share !== undefined ? { share: options.share } : {}),
      socket: options.socket ?? this.getGlobalSocketProxy(),
    });
  }

  createFlowTest(options: {
    payload?: any;
    user?: any;
    share?: TDynamicContext['$share'];
    emitted: SocketEmitCapture;
  }) {
    return this.createFlow({
      payload: options.payload,
      user: options.user,
      ...(options.share !== undefined ? { share: options.share } : {}),
      socket: this.websocketContextFactory.createCaptureProxy(options.emitted),
    });
  }

  createWebsocket(options: {
    method: string;
    url: string;
    body?: any;
    data?: any;
    user?: any;
    socket: TDynamicContext['$socket'];
    headers?: DynamicRequestContext['headers'];
    ip?: string | null;
    apiUrl?: string;
  }) {
    return this.createBase({
      body: options.body || {},
      data: options.data ?? options.body ?? {},
      user: options.user ?? null,
      req: {
        method: options.method,
        url: options.url,
        ip: options.ip ?? null,
        headers: options.headers ?? {},
        user: options.user ?? null,
      },
      socket: options.socket,
      apiRequest: {
        method: options.method,
        url: options.apiUrl ?? options.url,
        timestamp: new Date().toISOString(),
        ...(options.ip != null ? { ip: options.ip } : {}),
      },
    });
  }

  createWebsocketConnection(options: {
    gatewayPath: string;
    socketId: string;
    clientInfo?: any;
    user?: any;
  }) {
    return this.createWebsocket({
      method: 'WS_CONNECT',
      url: options.gatewayPath,
      body: options.clientInfo || {},
      data: options.clientInfo || {},
      user: options.user ?? null,
      headers: options.clientInfo?.headers,
      ip: options.clientInfo?.ip,
      socket: this.websocketContextFactory.createBoundProxy(
        options.gatewayPath,
        options.socketId,
      ),
    });
  }

  createWebsocketEvent(options: {
    gatewayPath: string;
    socketId: string;
    eventName: string;
    payload?: any;
    user?: any;
  }) {
    return this.createWebsocket({
      method: 'WS_EVENT',
      url: options.gatewayPath,
      apiUrl: `${options.gatewayPath}/${options.eventName}`,
      body: options.payload || {},
      data: options.payload || {},
      user: options.user ?? null,
      socket: this.websocketContextFactory.createBoundProxy(
        options.gatewayPath,
        options.socketId,
      ),
    });
  }

  createTestWebsocket(options: {
    method: string;
    url: string;
    body?: any;
    user?: any;
    headers?: DynamicRequestContext['headers'];
    socket: TDynamicContext['$socket'];
    correlationId: string;
  }) {
    const ctx = this.createWebsocket({
      method: options.method,
      url: options.url,
      body: options.body,
      data: options.body,
      user: options.user,
      headers: options.headers,
      socket: options.socket,
    });
    ctx.$api = {
      request: {
        method: options.method,
        url: options.url,
        timestamp: new Date().toISOString(),
        correlationId: options.correlationId,
      },
    };
    return ctx;
  }

  createTestWebsocketCapture(options: {
    method: string;
    url: string;
    body?: any;
    user?: any;
    headers?: DynamicRequestContext['headers'];
    correlationId: string;
  }) {
    const emitted: SocketEmitCapture = [];
    const ctx = this.createTestWebsocket({
      ...options,
      socket: this.websocketContextFactory.createCaptureProxy(emitted),
    });
    return { ctx, emitted };
  }

  private generateCorrelationId(): string {
    return `req_${Date.now()}_${Math.random().toString(36).substring(2, 11)}`;
  }
}
