import { AsyncLocalStorage } from 'node:async_hooks';
import { runWithIoAbortSignal } from '@enfyra/kernel';
import { knex } from 'knex';
import { describe, expect, it, vi } from 'vitest';

import { KnexService } from '../../src/engines/knex/knex.service';
import { KnexEntityManager } from '../../src/engines/knex/entity-manager';
import { KnexHookManagerService } from '../../src/engines/knex/services/knex-hook-manager.service';
import { RelationTransformer } from '../../src/engines/knex/utils/relation-transformer';
import { serializeTransactionClient } from '../../src/engines/knex/utils/transaction-serializer.util';
import { DynamicContextFactory } from '../../src/shared/services/dynamic-context.factory';

describe('Wave 3A regressions & SQL/tx integrity', () => {
  it('S3#1 + P2#4: binds active trx without replicationManager, preserves _single/_timeout across master routing, routes raw() inside trx, and skips 0-hook BEGIN/COMMIT', async () => {
    const serviceNoRep = new KnexHookManagerService({
      runtimeRegistryService: { getTableMetadata: vi.fn() } as any,
    });
    const trxCalls: any[] = [];
    const baseBuilder: any = {
      _single: { table: 'users', returning: ['id'] },
      _statements: [],
      _timeout: 5000,
      del: vi.fn(async () => 1),
      insert: vi.fn(async () => [1]),
      update: vi.fn(async () => 1),
      then: vi.fn((res: any) => Promise.resolve([]).then(res)),
    };
    baseBuilder.transacting = vi.fn((trx: any) => {
      trxCalls.push(trx);
      return baseBuilder;
    });
    const baseKnex: any = vi.fn(() => baseBuilder);
    baseKnex.transaction = vi.fn();

    const activeTrx: any = vi.fn();
    activeTrx.commit = vi.fn();
    const knexContext = new AsyncLocalStorage<any>();
    const cascadeContext = new AsyncLocalStorage<Map<string, any>>();

    const wrapped = serviceNoRep.wrapQueryBuilder(
      baseBuilder,
      baseKnex,
      () => baseKnex,
      knexContext,
      cascadeContext,
    );
    await wrapped.del();
    expect(baseKnex.transaction).not.toHaveBeenCalled();

    await knexContext.run(activeTrx, async () => {
      await wrapped.insert({ name: 'alice' });
    });
    expect(trxCalls).toEqual([activeTrx]);

    const serviceRep = new KnexHookManagerService({
      runtimeRegistryService: { getTableMetadata: vi.fn() } as any,
      replicationManager: {} as any,
    });
    serviceRep.addHook('beforeDelete', async (_t, args) => args);
    const createdMasterBuilders: any[] = [];
    const masterKnex: any = (tableName: string) => {
      const b: any = {
        _single: { table: tableName },
        _statements: [],
        del: vi.fn(async () => 1),
        insert: vi.fn(async () => [1]),
        update: vi.fn(async () => 1),
        transacting: vi.fn(() => b),
      };
      createdMasterBuilders.push(b);
      return b;
    };
    masterKnex.client = { id: 'master' };
    masterKnex.transaction = vi.fn(async (cb: any) => {
      const trx: any = (t: string) => masterKnex(t);
      trx.commit = vi.fn();
      trx.rollback = vi.fn();
      trx.isCompleted = () => false;
      return cb(trx);
    });
    const replicaKnex: any = { client: { id: 'replica' } };
    const replicaBuilder: any = {
      _single: { table: 'users', returning: ['id'] },
      _statements: [{ column: 'id', value: 1 }],
      _timeout: 3200,
      del: vi.fn(async () => 1),
      insert: vi.fn(async () => [1]),
      update: vi.fn(async () => 1),
    };
    const wrappedRep = serviceRep.wrapQueryBuilder(
      replicaBuilder,
      replicaKnex,
      () => masterKnex,
      knexContext,
      cascadeContext,
    );
    await wrappedRep.del();
    expect(masterKnex.transaction).toHaveBeenCalledOnce();
    expect(createdMasterBuilders[0]._single).toEqual({
      table: 'users',
      returning: ['id'],
    });
    expect(createdMasterBuilders[0]._timeout).toBe(3200);

    const trxRaw = vi.fn(async () => ({ rows: [{ ok: 1 }] }));
    const poolRaw = vi.fn();
    const knexSvc = new KnexService({
      envService: { get: () => undefined } as any,
      databaseConfigService: { getDbType: () => 'postgres' } as any,
      knexHookManagerService: {} as any,
      lazyRef: {} as any,
    });
    Object.assign(knexSvc as any, { knexInstance: { raw: poolRaw }, dbType: 'postgres' });
    await knexSvc.runWithTransaction(
      { raw: trxRaw, commit: vi.fn(), rollback: vi.fn() } as any,
      async () => {
        await knexSvc.raw('SELECT 1');
      },
    );
    expect(trxRaw).toHaveBeenCalledWith('SELECT 1', []);
    expect(poolRaw).not.toHaveBeenCalled();
  });

  it('S3#2: wraps cascade writes in transaction when relations are present, skips tx for known scalar-only writes under write lease, and reuses active trx', async () => {
    const metadata: Record<string, any> = {
      posts: {
        relations: [{ propertyName: 'tags', type: 'many-to-many' }],
      },
      notes: {
        relations: [],
      },
    };
    const runWithWriteLease = vi.fn(async (cb: any) => cb());
    const service = new KnexService({
      envService: { get: () => undefined } as any,
      databaseConfigService: { getDbType: () => 'mysql' } as any,
      knexHookManagerService: {} as any,
      lazyRef: {
        runtimeRegistryService: {
          getTableMetadata: (name: string) => metadata[name] ?? null,
        },
        mySqlRuntimeWriteBarrierService: { runWithWriteLease },
      } as any,
    });
    Object.assign(service as any, {
      dbType: 'mysql',
      hookManager: {
        getHooks: () => ({ beforeInsert: [], afterInsert: [] }),
        hasCustomWriteHooks: () => false,
      },
    });
    let txCalls = 0;
    const makeConnection = () => {
      const conn: any = () => ({
        insert: vi.fn(async () => [10]),
      });
      conn.transaction = vi.fn(async (cb: any) => {
        txCalls++;
        const trx: any = () => ({ insert: vi.fn(async () => [11]) });
        trx.commit = vi.fn();
        trx.rollback = vi.fn();
        trx.isCompleted = () => false;
        return cb(trx);
      });
      return conn;
    };
    const mockConn = makeConnection();
    Object.assign(service as any, { knexInstance: mockConn });

    await service.insertWithCascade('posts', { title: 'a', tags: [1] });
    expect(txCalls).toBe(1);

    await service.insertWithCascade('notes', { title: 'scalar-only' });
    expect(txCalls).toBe(1);
    expect(runWithWriteLease).toHaveBeenCalledTimes(2);

    const outerTrx: any = () => ({ insert: vi.fn(async () => [12]) });
    outerTrx.commit = vi.fn();
    await service.insertWithCascade('posts', { title: 'nested', tags: [2] }, outerTrx);
    expect(txCalls).toBe(1);
  });

  it('S3#3: serializeTransactionClient preserves Knex commit/rollback/savepoint lifecycle across pg & mysql2 while serializing per connection', async () => {
    interface FakeConn {
      id: number;
      stream: { destroyed: boolean };
      query: (...args: any[]) => void;
    }

    const createFakeKnex = (
      dialect: 'pg' | 'mysql2',
      conns: FakeConn[],
      onQuery: (conn: FakeConn, sql: string, done: (err?: Error | null) => void) => void,
    ) => {
      let nextIdx = 0;
      const k = knex({ client: dialect, pool: { min: 0, max: Math.max(1, conns.length) } });
      k.client.acquireConnection = async () => conns[nextIdx++ % conns.length]!;
      k.client.releaseConnection = async () => {};
      k.client.validateConnection = () => true;
      for (const conn of conns) {
        conn.query = (arg1: any, arg2: any, arg3?: any) => {
          const sql = typeof arg1 === 'string' ? arg1 : String(arg1?.sql ?? arg1?.text ?? '');
          const cb = typeof arg2 === 'function' ? arg2 : arg3;
          onQuery(conn, sql, (err?: Error | null) => {
            if (err) return cb(err);
            if (dialect === 'pg') {
              cb(null, { rows: [], rowCount: 0 });
            } else {
              cb(null, [], []);
            }
          });
        };
      }
      return k;
    };

    const makeConn = (id: number): FakeConn => ({
      id,
      stream: { destroyed: false },
      query: () => {},
    });

    for (const dialect of ['pg', 'mysql2'] as const) {
      const log: string[] = [];
      const k = createFakeKnex(dialect, [makeConn(1)], (_c, sql, done) => {
        log.push(sql);
        done(null);
      });
      try {
        await k.transaction(async (trx) => {
          serializeTransactionClient(trx);
          await trx.raw('SELECT 1');
        });
        expect(log).toEqual(['BEGIN;', 'SELECT 1', 'COMMIT;']);

        log.length = 0;
        await expect(
          k.transaction(async (trx) => {
            serializeTransactionClient(trx);
            await trx.raw('SELECT 1');
            throw new Error('boom');
          }),
        ).rejects.toThrow('boom');
        expect(log).toEqual(['BEGIN;', 'SELECT 1', 'ROLLBACK']);

        log.length = 0;
        await k.transaction(async (trx) => {
          serializeTransactionClient(trx);
          await trx.transaction(async (child) => {
            serializeTransactionClient(child);
            await child.raw('SELECT 2');
          });
          await expect(
            trx.transaction(async (child) => {
              serializeTransactionClient(child);
              throw new Error('inner');
            }),
          ).rejects.toThrow('inner');
        });
        expect(log.some((s) => s.startsWith('SAVEPOINT '))).toBe(true);
        expect(log.some((s) => s.startsWith('RELEASE SAVEPOINT '))).toBe(true);
        expect(log.some((s) => s.startsWith('ROLLBACK TO SAVEPOINT '))).toBe(true);
        expect(log[log.length - 1]).toBe('COMMIT;');
      } finally {
        await k.destroy();
      }
    }

    // 3. Concurrent serialization per connection & parallelism across connections
    {
      let active1 = 0;
      let max1 = 0;
      let totalActive = 0;
      let maxTotal = 0;
      const conn1 = makeConn(1);
      const conn2 = makeConn(2);
      const k = createFakeKnex('pg', [conn1, conn2], (conn, sql, done) => {
        if (sql.startsWith('SELECT ')) {
          totalActive++;
          maxTotal = Math.max(maxTotal, totalActive);
          if (conn === conn1) {
            active1++;
            max1 = Math.max(max1, active1);
          }
          setTimeout(() => {
            if (conn === conn1) active1--;
            totalActive--;
            done(null);
          }, 12);
          return;
        }
        done(null);
      });
      try {
        await Promise.all([
          k.transaction(async (trx1) => {
            serializeTransactionClient(trx1);
            await Promise.all([
              trx1.raw('SELECT 1'),
              trx1.raw('SELECT 2'),
              trx1.raw('SELECT 3'),
              trx1.raw('SELECT 4'),
              trx1.raw('SELECT 5'),
            ]);
          }),
          k.transaction(async (trx2) => {
            serializeTransactionClient(trx2);
            await trx2.raw('SELECT 6');
          }),
        ]);
        expect(max1).toBe(1);
        expect(maxTotal).toBe(2);
      } finally {
        await k.destroy();
      }
    }

    // 4 & 5. Commit/rollback while an earlier query is in flight + late query after commit
    for (const mode of ['commit', 'rollback'] as const) {
      let releaseFirst: (() => void) | undefined;
      let releaseEnd: (() => void) | undefined;
      const sqlDispatched: string[] = [];
      let endSqlArrived = false;
      const k = createFakeKnex('pg', [makeConn(1)], (_conn, sql, done) => {
        sqlDispatched.push(sql);
        if (sql === 'SELECT 1') {
          releaseFirst = () => done(null);
          return;
        }
        if (sql === 'COMMIT;' || sql === 'ROLLBACK') {
          endSqlArrived = true;
          releaseEnd = () => done(null);
          return;
        }
        done(null);
      });
      try {
        let caughtLate: unknown;
        let assertionError: unknown;
        const txPromise = k.transaction((trx) => {
          serializeTransactionClient(trx);
          void (async () => {
            try {
              const q1 = trx.raw('SELECT 1').then(() => 'ok');
              await new Promise((r) => setTimeout(r, 5));
              expect(sqlDispatched).toEqual(['BEGIN;', 'SELECT 1']);
              const endPromise =
                mode === 'commit'
                  ? trx.commit('done')
                  : trx.rollback(new Error('abort'));
              expect(trx.isCompleted()).toBe(true);
              expect(endSqlArrived).toBe(false);

              try {
                await trx.raw('SELECT late');
              } catch (err) {
                caughtLate = err;
              }

              releaseFirst?.();
              await q1;
              await new Promise((r) => setTimeout(r, 5));
              expect(endSqlArrived).toBe(true);
              releaseEnd?.();
              await endPromise;
            } catch (err) {
              assertionError = err;
              releaseFirst?.();
              releaseEnd?.();
              if (!trx.isCompleted()) {
                await trx.rollback(err).catch(() => {});
              }
            }
          })();
        });

        if (mode === 'commit') {
          await expect(txPromise).resolves.toBe('done');
        } else {
          await expect(txPromise).rejects.toThrow('abort');
        }
        expect(assertionError).toBeUndefined();
        expect((caughtLate as Error)?.message).toMatch(/Transaction query already complete/);
        expect(sqlDispatched).toEqual([
          'BEGIN;',
          'SELECT 1',
          mode === 'commit' ? 'COMMIT;' : 'ROLLBACK',
        ]);
      } finally {
        await k.destroy();
      }
    }

    // 7. Boundaries: non-transacting untouched, prototype untouched, idempotent, sync throw cleanup
    {
      const protoHolder = knex({ client: 'pg', pool: { min: 0, max: 1 } });
      const protoQueryBefore = Object.getPrototypeOf(protoHolder.client)._query;
      await protoHolder.destroy();
      const k = createFakeKnex('pg', [makeConn(1)], (_c, _sql, done) => done(null));
      try {
        expect(serializeTransactionClient({ client: { transacting: false, _query: () => {} } } as any)).toBeTruthy();
        await k.transaction(async (trx) => {
          const protoBefore = Object.getPrototypeOf(trx.client)._query;
          serializeTransactionClient(trx);
          const wrapped = (trx.client as any)._query;
          serializeTransactionClient(trx);
          expect((trx.client as any)._query).toBe(wrapped);
          expect(Object.getPrototypeOf(trx.client)._query).toBe(protoBefore);
          expect(protoBefore).toBe(protoQueryBefore);
        });
      } finally {
        await k.destroy();
      }

      const conn = { id: 99 };
      let shouldThrowSync = true;
      const syncClient: any = {
        transacting: true,
        _query: () => {
          if (shouldThrowSync) {
            shouldThrowSync = false;
            throw new Error('sync boom');
          }
          return Promise.resolve('recovered');
        },
      };
      serializeTransactionClient({ client: syncClient } as any);
      await expect(syncClient._query(conn, 'SELECT fail')).rejects.toThrow('sync boom');
      await expect(syncClient._query(conn, 'SELECT ok')).resolves.toBe('recovered');
    }
  });

  it('S3#4: abort inside $transaction.run blocks late repo calls and captured refs without autocommit until callback settles', async () => {
    const controller = new AbortController();
    const rawCreate = vi.fn(async () => ({ id: 1 }));
    const originalRepos = { records: { create: rawCreate } };
    const factory = new DynamicContextFactory({
      bcryptService: {} as any,
      userCacheService: {} as any,
      envService: { get: () => 'secret' } as any,
      databaseConfigService: { isMongoDb: () => false } as any,
      knexService: {
        transaction: async (cb: any) => cb({ commit: vi.fn(), rollback: vi.fn() }),
        runWithTransaction: async (_trx: any, cb: any) => cb(),
      } as any,
      mongoService: {} as any,
      websocketContextFactory: {} as any,
    });
    const ctx = factory.createBase({ repos: originalRepos });
    let capturedRepo: any;
    let releaseLate!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseLate = resolve;
    });
    let lateErrorFromCtx: unknown;
    let lateErrorFromCaptured: unknown;

    const runPromise = runWithIoAbortSignal(controller.signal, () =>
      ctx.$transaction.run(async () => {
        capturedRepo = ctx.$repos.records;
        await gate;
        try {
          await ctx.$repos.records.create({ data: { id: 2 } });
        } catch (err) {
          lateErrorFromCtx = err;
        }
        try {
          await capturedRepo.create({ data: { id: 3 } });
        } catch (err) {
          lateErrorFromCaptured = err;
        }
      }),
    );

    await new Promise((r) => setTimeout(r, 10));
    controller.abort();
    await expect(runPromise).rejects.toThrow('Operation aborted');

    expect(() => ctx.$repos.records.create({ data: { id: 4 } })).toThrow(
      'Operation aborted',
    );
    releaseLate();
    await new Promise((r) => setTimeout(r, 15));

    expect((lateErrorFromCtx as Error)?.message).toBe('Operation aborted');
    expect((lateErrorFromCaptured as Error)?.message).toBe('Operation aborted');
    expect(rawCreate).not.toHaveBeenCalled();
    expect(ctx.$repos).toBe(originalRepos);

    const preAborted = new AbortController();
    preAborted.abort();
    const cbSpy = vi.fn();
    await expect(
      runWithIoAbortSignal(preAborted.signal, () =>
        ctx.$transaction.run(cbSpy as any),
      ),
    ).rejects.toThrow('Operation aborted');
    expect(cbSpy).not.toHaveBeenCalled();
    expect(ctx.$repos).toBe(originalRepos);
  });

  it('S3#8 + S3#9: handles [null] and M2M null items in RelationTransformer, avoids mutating caller update payload, and isolates in-tx metadata cache', async () => {
    const metadata = {
      tables: new Map([
        [
          'posts',
          {
            relations: [
              { propertyName: 'author', type: 'many-to-one' },
              { propertyName: 'cover', type: 'one-to-one' },
              { propertyName: 'tags', type: 'many-to-many' },
            ],
          },
        ],
      ]),
    };
    const transformer = new RelationTransformer(
      { getMetadata: () => metadata } as any,
      { warn: vi.fn() } as any,
    );
    const transformed = await transformer.transformRelationsToFK('posts', {
      author: [null],
      cover: [null],
      tags: [null, { id: 3 }, 4],
    });
    expect(transformed.authorId).toBeNull();
    expect(transformed.coverId).toBeNull();
    expect(transformed._m2mRelations).toEqual([
      { relationName: 'tags', ids: [3, 4] },
    ]);

    const manager = new KnexEntityManager(
      (() => ({
        where: () => ({ update: vi.fn(async () => 1) }),
      })) as any,
      { beforeUpdate: [], afterUpdate: [] },
      'postgres',
    );
    const callerPayload = { title: 'x' };
    await manager.update('posts', 42, callerPayload);
    expect(callerPayload).toEqual({ title: 'x' });

    const service = new KnexService({
      envService: { get: () => undefined } as any,
      databaseConfigService: { getDbType: () => 'postgres' } as any,
      knexHookManagerService: {} as any,
      lazyRef: {} as any,
    });
    const trxConnection = vi.fn((table: string) => ({
      where: () => ({
        first: async () => (table === 'enfyra_table' ? { id: 1 } : undefined),
        select: async () => [{ name: 'tx_col', type: 'varchar' }],
      }),
    }));
    const resolvedInTx = await service.runWithTransaction(
      trxConnection as any,
      async () => (service as any).loadColumnTypesForTable('draft_tbl'),
    );
    expect(resolvedInTx?.get('tx_col')).toBe('varchar');
    expect((service as any).columnTypesMap.has('draft_tbl')).toBe(false);

    (service as any).columnTypesMap.set('cached_tbl', new Map([['a', 'int']]));
    (KnexEntityManager as any).idColumnCache.set('cached_tbl', true);
    service.invalidateMetadataCaches();
    expect((service as any).columnTypesMap.has('cached_tbl')).toBe(false);
    expect((KnexEntityManager as any).idColumnCache.has('cached_tbl')).toBe(false);
  });
});
