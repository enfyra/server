import { acknowledgeRuntimeLog, peekRuntimeLogs, setRuntimeLogInstance, setRuntimeLogFlush } from '../../../shared/runtime-log-buffer';
import type { Cradle } from '../../../wiring/cradle';
import type { PersistedRuntimeLogRecord } from '../../../shared/types/runtime-log.types';
import { getBootstrapLogMode } from '../../../shared/bootstrap-log-context';
import { clearStartupProgressLine } from '../../../shared/startup-log';
import { SYSTEM_TABLES } from '../../../shared/utils/system-tables.constants';

const TABLES = ['enfyra_system_error', 'enfyra_user_log'] as const;
const RETENTION_TARGETS = [
  { table: 'enfyra_system_error', column: 'occurredAt', optional: false },
  { table: 'enfyra_user_log', column: 'occurredAt', optional: false },
  { table: SYSTEM_TABLES.codeAudit, column: 'createdAt', optional: true },
] as const;

export class RuntimeLogWriterService {
  private timer: ReturnType<typeof setInterval> | undefined;
  private flushing: Promise<void> | undefined;
  private lastCleanup = 0;
  private lastFailure = 0;
  private readonly verifiedMongoCollections = new Set<string>();

  constructor(private readonly deps: Pick<Cradle, 'knexService' | 'mongoService' | 'databaseConfigService' | 'instanceService'>) {}

  start(): void {
    if (this.timer) return;
    setRuntimeLogInstance(this.deps.instanceService.getInstanceId());
    setRuntimeLogFlush(() => this.flush());
    this.timer = setInterval(() => { void this.flush(); }, 1000);
    this.timer.unref();
  }

  flush(): Promise<void> {
    if (this.flushing) return this.flushing;
    this.flushing = this.writeBatch().finally(() => { this.flushing = undefined; });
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

  private async writeBatch(): Promise<void> {
    try {
      const pending = peekRuntimeLogs();
      const needsCleanup = Date.now() - this.lastCleanup > 3600_000;
      if (pending.length === 0 && !needsCleanup) return;

      const mongo = this.deps.databaseConfigService.isMongoDb();
      const db = mongo ? this.deps.mongoService.getRawDb() : null;
      const knex = mongo ? null : this.deps.knexService.getUnscopedWriteKnex();

      if (pending.length > 0) {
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
              if (row[key] != null) row[key] = JSON.stringify(row[key]);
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
              if (!exists) return;
              this.verifiedMongoCollections.add(table);
            }
            const collection = db.collection(table);
            if (rows.length === 1 || typeof collection.bulkWrite !== 'function') {
              for (let i = 0; i < rows.length; i += 1) {
                const row = rows[i]!;
                await collection.updateOne(
                  { eventId: row.eventId },
                  { $setOnInsert: row },
                  { upsert: true, maxTimeMS: 2000 },
                );
                acknowledgeRuntimeLog(eventIds[i]!);
              }
            } else {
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
              for (const eventId of eventIds) acknowledgeRuntimeLog(eventId);
            }
          } else {
            const payload = rows.length === 1 ? rows[0]! : rows;
            await knex!(table)
              .insert(payload)
              .onConflict('eventId')
              .ignore()
              .timeout(2000);
            for (const eventId of eventIds) acknowledgeRuntimeLog(eventId);
          }
        }
      }

      if (needsCleanup) {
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
        this.lastCleanup = more ? 0 : Date.now();
      }
    } catch {
      if (getBootstrapLogMode() !== 'quiet' && Date.now() - this.lastFailure > 60_000) {
        this.lastFailure = Date.now();
        clearStartupProgressLine();
        process.stderr.write('[RuntimeLog] Database persistence unavailable; bounded memory buffer retained\n');
      }
    }
  }

  async onDestroy(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    await this.flush();
    setRuntimeLogFlush(undefined);
  }
}
