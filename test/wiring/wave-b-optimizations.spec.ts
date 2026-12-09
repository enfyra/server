import { Readable } from 'node:stream';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { GraphQLError } from 'graphql';
import { bodyParserMiddleware } from '../../src/http/middlewares/body-parser.middleware';
import { routeDetectMiddleware } from '../../src/http/middlewares/route-detect.middleware';
import { globalExceptionMiddleware } from '../../src/domain/exceptions/filters/global-exception.filter';
import { RuntimeLogWriterService } from '../../src/modules/admin/services/runtime-log-writer.service';
import { RuntimeQueueMetricsService } from '../../src/modules/admin/services/runtime-queue-metrics.service';
import { RedisPubSubService } from '../../src/engines/cache/services/redis-pubsub.service';
import {
  acknowledgeRuntimeLog,
  peekRuntimeLogs,
  recordSystemError,
  recordUserLog,
} from '../../src/shared/runtime-log-buffer';
import {
  Long,
  MongoClient,
  ObjectId,
  isMongoLong,
  isMongoObjectId,
} from '../../src/shared/utils/mongo-object-id.util';

function clearRuntimeLogs(): void {
  for (const item of peekRuntimeLogs(3000)) {
    acknowledgeRuntimeLog(item.record.eventId);
  }
}

describe('Wave B runtime and resource optimizations', () => {
  afterEach(() => {
    clearRuntimeLogs();
    vi.restoreAllMocks();
  });

  it('RuntimeQueueMetricsService reports null for retired websocket queues without opening them', async () => {
    const flowQueue = {
      getJobCounts: vi.fn().mockResolvedValue({
        waiting: 2,
        active: 1,
        delayed: 0,
        failed: 0,
      }),
    };
    const service = new RuntimeQueueMetricsService({ flowQueue: flowQueue as any });
    const queues = await service.getQueues();
    expect(queues).toEqual({
      flow: { waiting: 2, active: 1, delayed: 0, failed: 0, failedJobs: [] },
      websocketConnection: null,
      websocketEvent: null,
    });
  });

  it('RedisPubSubService reuses shared redis client for publish without disconnecting it on destroy', async () => {
    const sharedRedis = {
      publish: vi.fn().mockResolvedValue(1),
      ping: vi.fn().mockResolvedValue('PONG'),
      disconnect: vi.fn(),
    };
    const subStub = {
      status: 'ready',
      on: vi.fn(),
      once: vi.fn(),
      disconnect: vi.fn(),
    };
    const service = new RedisPubSubService({
      envService: { get: () => 'test-node' } as any,
      redis: sharedRedis as any,
    });
    (service as any).pub = sharedRedis;
    (service as any).sub = subStub;
    (service as any).ownsPubConnection = false;

    await service.publish('sync', { ok: true });
    expect(sharedRedis.publish).toHaveBeenCalledWith(
      'sync:test-node',
      JSON.stringify({ ok: true }),
    );

    service.onDestroy();
    expect(subStub.disconnect).toHaveBeenCalledTimes(1);
    expect(sharedRedis.disconnect).not.toHaveBeenCalled();
  });

  it('RuntimeLogWriterService batches multiple SQL rows into one insert and skips DB when idle', async () => {
    const timeout = vi.fn().mockResolvedValue([]);
    const ignore = vi.fn(() => ({ timeout }));
    const onConflict = vi.fn(() => ({ ignore }));
    const insert = vi.fn(() => ({ onConflict }));
    const getUnscopedWriteKnex = vi.fn(() => vi.fn(() => ({ insert })));
    const writer = new RuntimeLogWriterService({
      databaseConfigService: { isMongoDb: () => false },
      knexService: { getUnscopedWriteKnex },
      mongoService: {},
      instanceService: {},
    } as any);
    (writer as any).lastCleanup = Date.now();

    await writer.flush();
    expect(getUnscopedWriteKnex).not.toHaveBeenCalled();

    recordSystemError('err-1');
    recordSystemError('err-2');
    recordSystemError('err-3');
    await writer.flush();

    expect(insert).toHaveBeenCalledTimes(1);
    expect(Array.isArray(insert.mock.calls[0]?.[0])).toBe(true);
    expect(insert.mock.calls[0]?.[0]).toHaveLength(3);
    expect(peekRuntimeLogs()).toHaveLength(0);
  });

  it('RuntimeLogWriterService batches multiple Mongo rows into one bulkWrite and caches collection check', async () => {
    const bulkWrite = vi.fn().mockResolvedValue({});
    const hasNext = vi.fn().mockResolvedValue(true);
    const listCollections = vi.fn(() => ({ hasNext }));
    const collection = vi.fn(() => ({ bulkWrite }));
    const writer = new RuntimeLogWriterService({
      databaseConfigService: { isMongoDb: () => true },
      mongoService: { getRawDb: () => ({ listCollections, collection }) },
      knexService: {},
      instanceService: {},
    } as any);
    (writer as any).lastCleanup = Date.now();

    recordUserLog(['a']);
    recordUserLog(['b']);
    await writer.flush();

    expect(listCollections).toHaveBeenCalledTimes(1);
    expect(bulkWrite).toHaveBeenCalledTimes(1);
    expect(bulkWrite.mock.calls[0]?.[0]).toHaveLength(2);
    expect(peekRuntimeLogs()).toHaveLength(0);

    recordUserLog(['c']);
    recordUserLog(['d']);
    await writer.flush();

    expect(listCollections).toHaveBeenCalledTimes(1);
    expect(bulkWrite).toHaveBeenCalledTimes(2);
  });

  it('bodyParserMiddleware parses JSON across limit updates while reusing parsers for steady limits', async () => {
    let currentLimit = 1024;
    const mw = bodyParserMiddleware({
      getMaxRequestBodySizeBytes: () => currentLimit,
    } as any);

    const runJson = (payload: string) =>
      new Promise<{ body: unknown; err: unknown }>((resolve) => {
        const bytes = Buffer.from(payload, 'utf8');
        const req = Object.assign(Readable.from([bytes]), {
          method: 'POST',
          url: '/items',
          headers: {
            'content-type': 'application/json',
            'content-length': String(bytes.length),
          },
        });
        void mw(req as any, {} as any, (err?: unknown) =>
          resolve({ body: (req as any).body, err }),
        );
      });

    const first = await runJson('{"a":1}');
    expect(first.err).toBeUndefined();
    expect(first.body).toEqual({ a: 1 });

    currentLimit = 8;
    const rejected = await runJson('{"tooLarge":"payload-exceeding-8-bytes"}');
    expect(rejected.err).toBeDefined();
  });

  it('routeDetectMiddleware avoids duplicate storage helper creation and lazily instantiates $rateLimit', async () => {
    const existingStorage = { $upload: vi.fn() };
    const createStorageHelper = vi.fn(() => ({ $upload: vi.fn() }));
    const rateLimitCheck = vi.fn(async () => ({ allowed: true }));
    const mw = routeDetectMiddleware(
      {
        requireRoutes: () => [
          {
            path: '/items',
            methodConfigs: [{ available: true, method: { name: 'GET' } }],
          },
        ],
      } as any,
      { createReposProxy: () => ({}) } as any,
      { createStorageHelper } as any,
      { check: rateLimitCheck, reset: vi.fn(), status: vi.fn() } as any,
      { trigger: vi.fn() } as any,
      {
        createHttp: () => ({
          $helpers: {},
          $storage: existingStorage,
        }),
      } as any,
    );

    const req: any = {
      method: 'GET',
      path: '/items',
      url: '/items',
      headers: {},
      params: {},
      query: {},
    };
    await mw(req, {} as any, vi.fn());

    expect(createStorageHelper).not.toHaveBeenCalled();
    expect(req.routeData.context.$storage).toBe(existingStorage);
    expect('$rateLimit' in req.routeData.context.$helpers).toBe(true);
    const rateLimit = req.routeData.context.$helpers.$rateLimit;
    expect(req.routeData.context.$helpers.$rateLimit).toBe(rateLimit);
    await rateLimit.check('k', { maxRequests: 5, perSeconds: 60 });
    expect(rateLimitCheck).toHaveBeenCalledWith('k', {
      maxRequests: 5,
      perSeconds: 60,
    });
  });

  it('globalExceptionMiddleware preserves GraphQLError mapping without eager graphql import', () => {
    const res = {
      status: vi.fn().mockReturnThis(),
      setHeader: vi.fn(),
      getHeader: vi.fn(),
      json: vi.fn(),
    };
    globalExceptionMiddleware(
      new GraphQLError('Bad query', { extensions: { code: 'BAD_USER_INPUT' } }),
      { method: 'POST', url: '/items', headers: {} } as any,
      res as any,
      vi.fn(),
    );
    expect(res.status).toHaveBeenCalledWith(400);
    expect(res.json.mock.calls[0]?.[0]).toMatchObject({
      statusCode: 400,
      error: {
        code: 'GRAPHQL_ERROR',
        message: 'Bad query',
        details: { code: 'BAD_USER_INPUT' },
      },
    });
  });

  it('lazy Mongo driver proxies preserve construct, instanceof, and static methods', () => {
    const id = new ObjectId();
    const fromHex = ObjectId.createFromHexString(id.toHexString());
    expect(id instanceof ObjectId).toBe(true);
    expect(isMongoObjectId(id)).toBe(true);
    expect(ObjectId.isValid(id.toHexString())).toBe(true);
    expect(fromHex.toHexString()).toBe(id.toHexString());

    const longVal = Long.fromNumber(123456);
    expect(longVal instanceof Long).toBe(true);
    expect(Long.isLong(longVal)).toBe(true);
    expect(isMongoLong(longVal)).toBe(true);
    expect(longVal.toNumber()).toBe(123456);

    const client = new MongoClient('mongodb://127.0.0.1:27017/enfyra_test');
    expect(client instanceof MongoClient).toBe(true);
  });
});
