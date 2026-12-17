import { randomUUID } from 'crypto';
import { Logger } from '../../../shared/logger';
import { KnexService } from '../knex.service';
import { splitSqlStatements } from '../utils/migration/sql-statement-splitter.util';

export type MigrationStatus =
  | 'pending'
  | 'running'
  | 'completed'
  | 'failed'
  | 'rolled_back';

export type MigrationOperation = 'create' | 'update' | 'delete';

export interface MigrationJournalEntry {
  id?: number;
  uuid: string;
  tableName: string;
  operation: MigrationOperation;
  status: MigrationStatus;
  upScript: string | null;
  downScript: string | null;
  beforeSnapshot: any;
  errorMessage: string | null;
  startedAt: Date | null;
  completedAt: Date | null;
  createdAt?: Date;
}

export class MigrationJournalService {
  private readonly logger = new Logger(MigrationJournalService.name);
  private readonly knexService: KnexService;

  constructor(deps: { knexService: KnexService }) {
    this.knexService = deps.knexService;
  }

  private getKnex() {
    return this.knexService.getKnex();
  }

  async record(params: {
    tableName: string;
    operation: MigrationOperation;
    upScript: string;
    downScript: string;
    beforeSnapshot?: any;
  }): Promise<string> {
    const uuid = `mj-${randomUUID()}`;
    const knex = this.getKnex();

    await knex('enfyra_schema_migration').insert({
      uuid,
      tableName: params.tableName,
      operation: params.operation,
      status: 'pending',
      upScript: params.upScript || null,
      downScript: params.downScript || null,
      beforeSnapshot: params.beforeSnapshot
        ? JSON.stringify(params.beforeSnapshot)
        : null,
      createdAt: new Date(),
    });

    this.logger.log(
      `Journal recorded: ${uuid} [${params.operation}] ${params.tableName}`,
    );
    return uuid;
  }

  async markRunning(uuid: string): Promise<void> {
    const knex = this.getKnex();
    await knex('enfyra_schema_migration')
      .where({ uuid })
      .update({ status: 'running', startedAt: new Date() });
  }

  async markCompleted(uuid: string): Promise<void> {
    const knex = this.getKnex();
    await knex('enfyra_schema_migration')
      .where({ uuid })
      .update({ status: 'completed', completedAt: new Date() });
    this.logger.log(`Journal completed: ${uuid}`);
  }

  async markFailed(uuid: string, error: string): Promise<void> {
    const knex = this.getKnex();
    await knex('enfyra_schema_migration')
      .where({ uuid })
      .update({
        status: 'failed',
        errorMessage: error?.substring(0, 4000) || 'Unknown error',
        completedAt: new Date(),
      });
    this.logger.warn(`Journal failed: ${uuid} — ${error?.substring(0, 200)}`);
  }

  async markRolledBack(uuid: string): Promise<void> {
    const knex = this.getKnex();
    await knex('enfyra_schema_migration')
      .where({ uuid })
      .update({ status: 'rolled_back', completedAt: new Date() });
    this.logger.warn(`Journal rolled back: ${uuid}`);
  }

  async executeRollback(uuid: string): Promise<void> {
    const knex = this.getKnex();
    const entry = await knex('enfyra_schema_migration')
      .where({ uuid })
      .first();

    if (!entry || !entry.downScript) {
      this.logger.warn(
        `No downScript found for journal ${uuid}, skipping rollback`,
      );
      if (entry) await this.markRolledBack(uuid);
      return;
    }

    const statements = splitSqlStatements(
      entry.downScript,
      String((knex as any)?.client?.config?.client ?? ''),
    );

    this.logger.warn(
      `Executing rollback for ${uuid}: ${statements.length} statement(s)`,
    );

    const failures: string[] = [];
    for (let i = statements.length - 1; i >= 0; i--) {
      const stmt = statements[i];
      if (!stmt) continue;
      try {
        await knex.raw(stmt);
        this.logger.log(`  Rollback [${i + 1}]: ${stmt.substring(0, 80)}`);
      } catch (error: any) {
        const code = error?.code ?? '';
        const tableGone = code === '42P01' || code === 'ER_NO_SUCH_TABLE';
        if (tableGone) {
          continue;
        }
        failures.push(`[${i + 1}] ${stmt.substring(0, 80)}: ${error.message}`);
        this.logger.warn(
          `  Rollback failed [${i + 1}]: ${stmt.substring(0, 80)} — ${error.message}`,
        );
      }
    }

    if (failures.length > 0) {
      throw new Error(
        `Rollback for ${uuid} had ${failures.length} failed statement(s): ${failures.join('; ')}`,
      );
    }

    if (entry.beforeSnapshot && entry.tableName) {
      try {
        const snapshot = typeof entry.beforeSnapshot === 'string'
          ? JSON.parse(entry.beforeSnapshot)
          : entry.beforeSnapshot;
        const restoreFields: Record<string, any> = {};
        if (snapshot.uniques !== undefined) restoreFields.uniques = JSON.stringify(snapshot.uniques);
        if (snapshot.indexes !== undefined) restoreFields.indexes = JSON.stringify(snapshot.indexes);
        if (Object.keys(restoreFields).length > 0) {
          await knex('enfyra_table')
            .where('name', entry.tableName)
            .update(restoreFields);
          this.logger.log(`  Restored metadata for ${entry.tableName} from beforeSnapshot`);
        }
      } catch (metaErr: any) {
        this.logger.warn(
          `  Metadata restore skipped for ${entry.tableName}: ${metaErr.message}`,
        );
      }
    }

    await this.markRolledBack(uuid);
  }

  async recoverPending(): Promise<void> {
    const knex = this.getKnex();
    let pending: any[];

    try {
      pending = await knex('enfyra_schema_migration')
        .whereIn('status', ['pending', 'running', 'failed'])
        .select('*');
    } catch (error: any) {
      const isMissingTable =
        error?.code === '42P01' ||
        error?.errno === 1146;
      if (isMissingTable) {
        this.logger.warn(
          'enfyra_schema_migration table not found, skipping recovery',
        );
        return;
      }
      throw error;
    }

    if (pending.length === 0) return;

    this.logger.warn(
      `Found ${pending.length} unresolved migration(s), rolling back...`,
    );

    const unrecovered: string[] = [];
    for (const entry of pending) {
      this.logger.warn(
        `Recovering ${entry.uuid} [${entry.operation}] ${entry.tableName}`,
      );
      try {
        await this.executeRollback(entry.uuid);
        this.logger.warn(
          `Recovery completed for ${entry.uuid} — DDL rolled back, metadata was not changed (DDL-first pattern)`,
        );
      } catch (error: any) {
        unrecovered.push(`${entry.uuid}: ${error.message}`);
        this.logger.error(
          `Recovery failed for ${entry.uuid}: ${error.message}`,
        );
      }
    }

    await this.cleanupStalePending();

    if (unrecovered.length > 0) {
      throw new Error(
        `Schema migration recovery failed for ${unrecovered.length} journal(s), boot cannot continue: ${unrecovered.join('; ')}`,
      );
    }
  }

  async cleanupStalePending(): Promise<void> {
    const knex = this.getKnex();
    const staleThresholdMs = 3600000;
    const staleCutoff = new Date(Date.now() - staleThresholdMs);

    try {
      const stale = await knex('enfyra_schema_migration')
        .whereIn('status', ['pending', 'running'])
        .where('startedAt', '<', staleCutoff)
        .select('uuid', 'tableName', 'createdAt', 'startedAt');

      if (stale.length === 0) return;

      this.logger.warn(
        `Found ${stale.length} stale pending journal(s) (>1h old), marking as failed...`,
      );

      for (const entry of stale) {
        const ageMs = Date.now() - new Date(entry.createdAt).getTime();
        this.logger.warn(
          `Marking stale journal ${entry.uuid} as failed (age: ${Math.round(ageMs / 1000)}s)`,
        );
        await knex('enfyra_schema_migration')
          .where({ uuid: entry.uuid })
          .update({
            status: 'failed',
            errorMessage:
              'Stale migration - automatically marked as failed during recovery',
            completedAt: new Date(),
          });
      }
    } catch (error: any) {
      this.logger.error(
        `Failed to cleanup stale pending journals: ${error.message}`,
      );
    }
  }

  async cleanup(maxAgeDays = 7): Promise<void> {
    const knex = this.getKnex();
    const cutoff = new Date(Date.now() - maxAgeDays * 24 * 60 * 60 * 1000);
    try {
      const deleted = await knex('enfyra_schema_migration')
        .whereIn('status', ['completed', 'rolled_back'])
        .where('completedAt', '<', cutoff)
        .delete();
      if (deleted > 0) {
        this.logger.log(`Cleaned up ${deleted} old journal entries`);
      }
    } catch {}
  }
}
