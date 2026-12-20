import {
  acknowledgeRuntimeLogs,
  peekRuntimeLogs,
  setRuntimeLogFlush,
  setRuntimeLogInstance,
} from '../../../shared/runtime-log-buffer';
import type { Cradle } from '../../../wiring/cradle';
import type { PersistedRuntimeLogRecord } from '../../../shared/types/runtime-log.types';
import { getBootstrapLogMode } from '../../../shared/bootstrap-log-context';
import { clearStartupProgressLine } from '../../../shared/startup-log';
import { SYSTEM_TABLES } from '../../../shared/utils/system-tables.constants';

const DRAIN_BATCH_SIZE = 200;
const MAX_DRAIN_BATCHES = 10;
const MAX_ROW_RETRIES = 3;
const MAX_ISOLATION_CONSECUTIVE_FAILURES = 3;
const CLEANUP_INTERVAL_MS = 3600_000;
const CLEANUP_MORE_BACKOFF_MS = 60_000;
const CLEANUP_INITIAL_DELAY_MS = 60_000;
const CLEANUP_INITIAL_JITTER_MS = 30_000;
const CLEANUP_FAILURE_BACKOFF_MS = 60_000;
const CLEANUP_LOCK_TTL_MS = 120_000;
const TABLES = ['enfyra_system_error', 'enfyra_user_log'] as const;
const RETENTION_TARGETS = [
  { table: 'enfyra_system_error', column: 'occurredAt', optional: false },
  { table: 'enfyra_user_log', column: 'occurredAt', optional: false },
  { table: SYSTEM_TABLES.codeAudit, column: 'createdAt', optional: true },
] as const;

export class RuntimeLogWriterService {
  private timer: ReturnType<typeof setInterval> | undefined;
  private flushing: Promise<void> | undefined;
  private flushRequested = false;
  private destroyed = false;
  private lastCleanup =
    Date.now() -
    CLEANUP_INTERVAL_MS +
    CLEANUP_INITIAL_DELAY_MS +
    Math.floor(Math.random() * CLEANUP_INITIAL_JITTER_MS);
  private lastFailure = 0;
  private readonly verifiedMongoCollections = new Set<string>();
  private readonly rowFailures = new Map<string, number>();

  constructor(
    private readonly deps: Pick<
      Cradle,
      'knexService' | 'mongoService' | 'databaseConfigService' | 'instanceService'
    > & { redis?: Cradle['redis']; envService?: Cradle['envService'] },
  ) {}

  start(): void {
    if (this.timer) return;
    this.destroyed = false;
    setRuntimeLogInstance(this.deps.instanceService.getInstanceId());
    setRuntimeLogFlush(() => this.flush());
    this.timer = setInterval(() => { void this.flush(); }, 1000);
    this.timer.unref();
  }

  flush(): Promise<void> {
    this.flushRequested = true;
    if (this.flushing) return this.flushing;
    const run = async (): Promise<void> => {
      while (this.flushRequested) {
        this.flushRequested = false;
        const ok = await this.writeBatch();
        if (!ok) break;
      }
    };
    this.flushing = run().finally(() => {
      this.flushing = undefined;
    });
    return this.flushing;
  }

  async assertReady(): Promise<void> {
    for (const table of TABLES) {
      const exists = this.deps.databaseConfigService.isMongoDb()
        ? await this.deps.mongoService.getRawDb().listCollections({ name: table }, { nameOnly: true }).hasNext()
        : await this.deps.knexService.getUnscopedWriteKnex().schema.hasTable(table);
      if (!exists) throw new Error(`Runtime log table ${table} is missing; run the complete bootstrap upgrade`);
    }
  }

  private ack(eventIds: readonly string[]): void {
    acknowledgeRuntimeLogs(eventIds);
    for (const id of eventIds) {
      this.rowFailures.delete(id);
    }
  }

  private isPoisonRowError(error: unknown): boolean {
    const code = String((error as any)?.code ?? '');
    const errno = Number((error as any)?.errno);
    const msg = String((error as any)?.message ?? '').toLowerCase();
    if (/^22[0-9A-Z]{3}$/.test(code)) return true;
    if (code === '23502' || code === '23503' || code === '23514') return true;
    if (
      errno === 1264 ||
      errno === 1265 ||
      errno === 1364 ||
      errno === 1366 ||
      errno === 1406 ||
      errno === 3819
    ) {
      return true;
    }
    if (code === '121' || msg.includes('document failed validation')) {
      return true;
    }
    return false;
  }

  private recordRowFailure(eventId: string, error: unknown): boolean {
    if (!this.isPoisonRowError(error)) return false;
    const next = (this.rowFailures.get(eventId) ?? 0) + 1;
    if (next >= MAX_ROW_RETRIES) {
      this.ack([eventId]);
      if (getBootstrapLogMode() !== 'quiet') {
        clearStartupProgressLine();
        process.stderr.write(
          '[RuntimeLog] Dropped malformed log record after repeated write failures\n',
        );
      }
      return true;
    }
    if (!this.rowFailures.has(eventId) && this.rowFailures.size >= 2500) {
      const oldest = this.rowFailures.keys().next().value;
      if (oldest !== undefined) this.rowFailures.delete(oldest);
    }
    this.rowFailures.set(eventId, next);
    return false;
  }

  private async writeBatch(): Promise<boolean> {
    const needsCleanup = Date.now() - this.lastCleanup > CLEANUP_INTERVAL_MS;
    try {
      let pending = peekRuntimeLogs(DRAIN_BATCH_SIZE);
      if (pending.length === 0 && !needsCleanup) return true;

      const mongo = this.deps.databaseConfigService.isMongoDb();
      const db = mongo ? this.deps.mongoService.getRawDb() : null;
      const knex = mongo ? null : this.deps.knexService.getUnscopedWriteKnex();
      const failedInPass = new Set<string>();

      for (let batch = 0; batch < MAX_DRAIN_BATCHES; batch++) {
        if (batch > 0) {
          pending = peekRuntimeLogs(DRAIN_BATCH_SIZE + failedInPass.size)
            .filter((item) => !failedInPass.has(item.record.eventId))
            .slice(0, DRAIN_BATCH_SIZE);
        }
        if (pending.length === 0) break;

        let progressed = false;
        const grouped = new Map<
          string,
          { eventIds: string[]; rows: PersistedRuntimeLogRecord[] }
        >();
        const now = new Date();
        for (const item of pending) {
          const row: PersistedRuntimeLogRecord = {
            ...item.record,
            occurredAt: new Date(item.record.occurredAt),
            createdAt: now,
            updatedAt: now,
          };
          if (!db) {
            for (const key of ['details', 'entries'] as const) {
              if (row[key] != null) {
                row[key] = item.serializedFields?.[key] ?? JSON.stringify(row[key]);
              }
            }
          }
          let bucket = grouped.get(item.table);
          if (!bucket) {
            bucket = { eventIds: [], rows: [] };
            grouped.set(item.table, bucket);
          }
          bucket.eventIds.push(item.record.eventId);
          bucket.rows.push(row);
        }

        for (const [table, { eventIds, rows }] of grouped) {
          if (db) {
            if (!this.verifiedMongoCollections.has(table)) {
              const exists = await db
                .listCollections({ name: table }, { nameOnly: true })
                .hasNext();
              if (!exists) return false;
              this.verifiedMongoCollections.add(table);
            }
            const collection = db.collection(table);
            if (rows.length === 1 || typeof collection.bulkWrite !== 'function') {
              for (let i = 0; i < rows.length; i += 1) {
                const row = rows[i]!;
                const eventId = eventIds[i]!;
                try {
                  await collection.updateOne(
                    { eventId: row.eventId },
                    { $setOnInsert: row },
                    { upsert: true, maxTimeMS: 2000 },
                  );
                  this.ack([eventId]);
                  progressed = true;
                } catch (err) {
                  if (this.recordRowFailure(eventId, err)) {
                    progressed = true;
                    continue;
                  }
                  if (this.isPoisonRowError(err)) {
                    failedInPass.add(eventId);
                    continue;
                  }
                  throw err;
                }
              }
            } else {
              try {
                await collection.bulkWrite(
                  rows.map((row) => ({
                    updateOne: {
                      filter: { eventId: row.eventId },
                      update: { $setOnInsert: row },
                      upsert: true,
                    },
                  })),
                  { ordered: false, maxTimeMS: 2000 },
                );
                this.ack(eventIds);
                progressed = true;
              } catch (err: any) {
                if (Array.isArray(err?.writeErrors) && err.writeErrors.length > 0) {
                  const failedByIndex = new Map<number, unknown>();
                  for (const writeErr of err.writeErrors) {
                    if (typeof writeErr?.index === 'number') {
                      failedByIndex.set(writeErr.index, writeErr);
                    }
                  }
                  const succeededIds = eventIds.filter((_, idx) => !failedByIndex.has(idx));
                  if (succeededIds.length > 0) {
                    this.ack(succeededIds);
                    progressed = true;
                  }
                  for (const [idx, writeErr] of failedByIndex) {
                    const eventId = eventIds[idx];
                    if (eventId) {
                      if (this.recordRowFailure(eventId, writeErr)) {
                        progressed = true;
                      } else {
                        failedInPass.add(eventId);
                      }
                    }
                  }
                  if (!progressed) return false;
                } else {
                  throw err;
                }
              }
            }
          } else {
            if (rows.length === 1) {
              try {
                await knex!(table)
                  .insert(rows[0]!)
                  .onConflict('eventId')
                  .ignore()
                  .timeout(2000);
                this.ack(eventIds);
                progressed = true;
              } catch (err) {
                if (this.isPoisonRowError(err)) {
                  if (this.recordRowFailure(eventIds[0]!, err)) {
                    progressed = true;
                  } else {
                    failedInPass.add(eventIds[0]!);
                  }
                } else {
                  throw err;
                }
              }
            } else {
              try {
                await knex!(table)
                  .insert(rows)
                  .onConflict('eventId')
                  .ignore()
                  .timeout(2000);
                this.ack(eventIds);
                progressed = true;
              } catch (batchErr) {
                let anySucceeded = false;
                let consecutiveFailures = 0;
                for (let i = 0; i < rows.length; i += 1) {
                  const eventId = eventIds[i]!;
                  try {
                    await knex!(table)
                      .insert(rows[i]!)
                      .onConflict('eventId')
                      .ignore()
                      .timeout(2000);
                    this.ack([eventId]);
                    anySucceeded = true;
                    progressed = true;
                    consecutiveFailures = 0;
                  } catch (rowErr) {
                    consecutiveFailures += 1;
                    if (this.recordRowFailure(eventId, rowErr)) {
                      progressed = true;
                      consecutiveFailures = 0;
                    } else if (
                      !anySucceeded &&
                      !this.isPoisonRowError(rowErr) &&
                      consecutiveFailures >= MAX_ISOLATION_CONSECUTIVE_FAILURES
                    ) {
                      throw batchErr;
                    } else {
                      failedInPass.add(eventId);
                    }
                  }
                }
              }
            }
          }
        }

        if (!progressed) break;
      }

      if (needsCleanup) {
        const redis = this.deps.redis;
        const lockKey = redis
          ? `${this.deps.envService?.get('NODE_NAME') || 'enfyra'}:runtime_log_retention:lock`
          : null;
        const lockToken = lockKey ? this.deps.instanceService.getInstanceId() : null;
        let lockAcquired = true;
        if (redis && lockKey && lockToken) {
          try {
            lockAcquired =
              (await redis.set(lockKey, lockToken, 'PX', CLEANUP_LOCK_TTL_MS, 'NX')) === 'OK';
          } catch {
            lockAcquired = true;
          }
        }
        if (!lockAcquired) {
          this.lastCleanup = Date.now() - CLEANUP_INTERVAL_MS + CLEANUP_FAILURE_BACKOFF_MS;
        } else {
          try {
            const cutoff = new Date(Date.now() - 30 * 86400_000);
            let more = false;
            for (const target of RETENTION_TARGETS) {
              try {
                if (db) {
                  if (target.optional && !await db.listCollections({ name: target.table }, { nameOnly: true }).hasNext()) continue;
                  const ids = await db.collection(target.table).find({ [target.column]: { $lt: cutoff } }, { projection: { _id: 1 }, maxTimeMS: 2000 }).limit(500).toArray();
                  more ||= ids.length === 500;
                  if (ids.length) await db.collection(target.table).deleteMany({ _id: { $in: ids.map((row) => row._id) } }, { maxTimeMS: 2000 });
                } else {
                  if (target.optional && !await knex!.schema?.hasTable?.(target.table)) continue;
                  const ids = await knex!<{ id: string | number }>(target.table).where(target.column, '<', cutoff).select('id').limit(500).timeout(2000);
                  more ||= ids.length === 500;
                  if (ids.length) await knex!(target.table).whereIn('id', ids.map((row) => row.id)).delete().timeout(2000);
                }
              } catch (error) {
                if (!target.optional) throw error;
              }
            }
            this.lastCleanup = more
              ? Date.now() - CLEANUP_INTERVAL_MS + CLEANUP_MORE_BACKOFF_MS
              : Date.now();
          } catch (cleanupErr) {
            this.lastCleanup = Date.now() - CLEANUP_INTERVAL_MS + CLEANUP_FAILURE_BACKOFF_MS;
            throw cleanupErr;
          } finally {
            if (redis && lockKey && lockToken) {
              await redis
                .eval(
                  `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end return 0`,
                  1,
                  lockKey,
                  lockToken,
                )
                .catch(() => undefined);
            }
          }
        }
      }
      return true;
    } catch {
      if (needsCleanup) {
        this.lastCleanup = Date.now() - CLEANUP_INTERVAL_MS + CLEANUP_FAILURE_BACKOFF_MS;
      }
      if (getBootstrapLogMode() !== 'quiet' && Date.now() - this.lastFailure > 60_000) {
        this.lastFailure = Date.now();
        clearStartupProgressLine();
        process.stderr.write('[RuntimeLog] Database persistence unavailable; bounded memory buffer retained\n');
      }
      return false;
    }
  }

  async onDestroy(): Promise<void> {
    this.destroyed = true;
    clearInterval(this.timer);
    this.timer = undefined;
    await this.flush();
    setRuntimeLogFlush(undefined);
  }
}
