import { beforeEach, describe, expect, it, vi } from 'vitest';
import { acknowledgeRuntimeLog, getRuntimeLogBufferStats, peekRuntimeLogs, recordSystemError, recordUserLog, sanitizeRuntimeLog } from '../../src/shared/runtime-log-buffer';
import { RuntimeLogWriterService } from '../../src/modules/admin';
import { runWithBootstrapLogMode } from '../../src/shared/bootstrap-log-context';
import { logStore } from '../../src/shared/log-store';

function clear() { for (const item of peekRuntimeLogs(3000)) acknowledgeRuntimeLog(item.record.eventId); }

describe('database runtime logs', () => {
  beforeEach(clear);
  it('retains structured errors and correlation without secrets or circular values', () => {
    const detail: any = { authorization: 'private', nested: { apiKey: 'private' }, message: 'Bearer private' }; detail.self = detail;
    logStore.run({ correlationId: 'req_test' }, () => recordSystemError('Failure', { context: 'Worker', ...detail }));
    const [event] = peekRuntimeLogs();
    expect(event.table).toBe('enfyra_system_error');
    expect(event.record.correlationId).toBe('req_test');
    expect(JSON.stringify(event)).not.toContain('private');
    expect(sanitizeRuntimeLog(detail)).toHaveProperty('self', '[Circular]');
  });
  it('normalizes unknown metadata without treating malformed status or event data as typed values', () => {
    recordSystemError('Failure', { statusCode: '500', data: null, sourceId: 42 });
    recordSystemError('Failure', { statusCode: 503, data: { event: 'worker_failure' } });
    const [malformed, valid] = peekRuntimeLogs();
    expect(malformed.record.statusCode).toBeNull();
    expect(malformed.record.code).toBe('SYSTEM_ERROR');
    expect(malformed.record.sourceId).toBe('42');
    expect(valid.record.statusCode).toBe(503);
    expect(valid.record.code).toBe('worker_failure');
    expect(sanitizeRuntimeLog(Object.assign(new Error('private failure'), { code: 403 }))).toHaveProperty('code', 403);
  });
  it('acknowledges each buffered record once without losing byte accounting', () => {
    recordSystemError('first');
    recordSystemError('second');
    const [first] = peekRuntimeLogs();
    if (!first) throw new Error('Missing buffered record');
    const initial = getRuntimeLogBufferStats();
    acknowledgeRuntimeLog(first.record.eventId);
    const acknowledged = getRuntimeLogBufferStats();
    expect(acknowledged.pending).toBe(initial.pending - 1);
    expect(acknowledged.bytes).toBe(initial.bytes - first.bytes);
    acknowledgeRuntimeLog(first.record.eventId);
    expect(getRuntimeLogBufferStats()).toEqual(acknowledged);
    clear();
    expect(getRuntimeLogBufferStats().bytes).toBe(0);
  });

  it('bounds user entries and queue memory', () => {
    recordUserLog(Array.from({ length: 300 }, () => 'x'.repeat(9000)));
    const [event] = peekRuntimeLogs();
    expect(event.record.truncated).toBe(true);
    expect(event.bytes).toBeLessThan(65536);
    for (let n = 0; n < 2200; n++) recordSystemError('error');
    expect(getRuntimeLogBufferStats().pending).toBeLessThanOrEqual(2000);
    expect(getRuntimeLogBufferStats().bytes).toBeLessThanOrEqual(8 * 1024 * 1024);
    expect(getRuntimeLogBufferStats().dropped).toBeGreaterThan(0);
  });
  it('retains failed writes and retries the same id outside the request transaction', async () => {
    recordSystemError('DB failure');
    const id = peekRuntimeLogs()[0].record.eventId;
    const timeout = vi.fn().mockRejectedValueOnce(new Error('unavailable')).mockResolvedValue([]);
    const ignore = vi.fn(() => ({ timeout }));
    const insert = vi.fn(() => ({ onConflict: vi.fn(() => ({ ignore })) }));
    const knex = vi.fn(() => ({ insert }));
    const writer = new RuntimeLogWriterService({ databaseConfigService: { isMongoDb: () => false }, knexService: { getUnscopedWriteKnex: () => knex }, mongoService: {}, instanceService: {} } as any);
    (writer as any).lastCleanup = Date.now();
    await writer.flush();
    expect(peekRuntimeLogs()[0].record.eventId).toBe(id);
    await writer.flush();
    expect(peekRuntimeLogs()).toHaveLength(0);
    expect(insert.mock.calls[0][0].eventId).toBe(insert.mock.calls[1][0].eventId);
  });
  it('uses Mongo raw collection upsert and never creates a collection before provisioning', async () => {
    recordUserLog(['one']);
    const updateOne = vi.fn().mockResolvedValue({});
    const hasNext = vi.fn().mockResolvedValueOnce(false).mockResolvedValue(true);
    const collection = vi.fn(() => ({ updateOne }));
    const writer = new RuntimeLogWriterService({ databaseConfigService: { isMongoDb: () => true }, mongoService: { getRawDb: () => ({ listCollections: () => ({ hasNext }), collection }) }, knexService: {}, instanceService: {} } as any);
    (writer as any).lastCleanup = Date.now();
    await writer.flush(); expect(updateOne).not.toHaveBeenCalled(); expect(peekRuntimeLogs()).toHaveLength(1);
    await writer.flush(); expect(peekRuntimeLogs()).toHaveLength(0);
    expect(updateOne).toHaveBeenCalledWith(expect.objectContaining({ eventId: expect.any(String) }), expect.objectContaining({ $setOnInsert: expect.objectContaining({ entries: ['one'] }) }), { upsert: true, maxTimeMS: 2000 });
  });

  it('prunes enfyra_audit records older than 30 days alongside runtime log tables', async () => {
    const deletedByTable: Record<string, Array<string | number>> = {};
    const whereColumns: Record<string, string> = {};
    const knex = Object.assign(
      vi.fn((table: string) => ({
        where: vi.fn((column: string) => {
          whereColumns[table] = column;
          return {
            select: vi.fn(() => ({
              limit: vi.fn(() => ({
                timeout: vi.fn(async () =>
                  table === 'enfyra_audit' ? [{ id: 77 }] : [],
                ),
              })),
            })),
          };
        }),
        whereIn: vi.fn((_column: string, ids: Array<string | number>) => ({
          delete: vi.fn(() => ({
            timeout: vi.fn(async () => {
              deletedByTable[table] = ids;
              return ids.length;
            }),
          })),
        })),
      })),
      {
        schema: {
          hasTable: vi.fn(async () => true),
        },
      },
    );
    const writer = new RuntimeLogWriterService({
      databaseConfigService: { isMongoDb: () => false },
      knexService: { getUnscopedWriteKnex: () => knex },
      mongoService: {},
      instanceService: {},
    } as any);
    (writer as any).lastCleanup = 0;

    await writer.flush();

    expect(whereColumns).toEqual({
      enfyra_system_error: 'occurredAt',
      enfyra_user_log: 'occurredAt',
      enfyra_audit: 'createdAt',
    });
    expect(deletedByTable).toEqual({ enfyra_audit: [77] });
  });

  it('drains 450 buffered records across bounded batches in a single flush', async () => {
    for (let i = 0; i < 450; i++) {
      recordSystemError(`err_${i}`);
    }
    expect(getRuntimeLogBufferStats().pending).toBe(450);

    const insertBatches: number[] = [];
    const timeout = vi.fn().mockResolvedValue([]);
    const ignore = vi.fn(() => ({ timeout }));
    const insert = vi.fn((payload: any[]) => {
      insertBatches.push(Array.isArray(payload) ? payload.length : 1);
      return { onConflict: vi.fn(() => ({ ignore })) };
    });
    const knex = vi.fn(() => ({ insert }));
    const writer = new RuntimeLogWriterService({
      databaseConfigService: { isMongoDb: () => false },
      knexService: { getUnscopedWriteKnex: () => knex },
      mongoService: {},
      instanceService: {},
    } as any);
    (writer as any).lastCleanup = Date.now();

    await writer.flush();

    expect(insertBatches).toEqual([200, 200, 50]);
    expect(getRuntimeLogBufferStats().pending).toBe(0);
    expect(getRuntimeLogBufferStats().bytes).toBe(0);
  });
});

it('keeps unavailable DB logging silent during quiet boot and reports after boot', async () => {
  const stderr = vi.spyOn(process.stderr, 'write').mockImplementation(() => true);
  const writer = new RuntimeLogWriterService({
    databaseConfigService: { isMongoDb: () => false },
    knexService: { getUnscopedWriteKnex: () => { throw new Error('unavailable'); } },
  } as any);
  try {
    (writer as any).lastCleanup = 0;
    await runWithBootstrapLogMode('quiet', () => writer.flush());
    expect(stderr).not.toHaveBeenCalled();
    (writer as any).lastCleanup = 0;
    await writer.flush();
    expect(stderr).toHaveBeenCalledTimes(1);
  } finally { stderr.mockRestore(); }
});

it('defers initial retention sweep and applies failure backoff instead of retrying every tick', async () => {
  const getUnscopedWriteKnex = vi.fn(() => {
    throw new Error('timeout');
  });
  const stderr = vi.spyOn(process.stderr, 'write').mockImplementation(() => true);
  const writer = new RuntimeLogWriterService({
    databaseConfigService: { isMongoDb: () => false },
    knexService: { getUnscopedWriteKnex },
    mongoService: {},
    instanceService: {},
  } as any);
  try {
    await writer.flush();
    expect(getUnscopedWriteKnex).not.toHaveBeenCalled();

    (writer as any).lastCleanup = 0;
    await writer.flush();
    expect(getUnscopedWriteKnex).toHaveBeenCalledTimes(1);

    await writer.flush();
    expect(getUnscopedWriteKnex).toHaveBeenCalledTimes(1);
  } finally {
    stderr.mockRestore();
  }
});
