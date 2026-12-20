import { createHash, randomUUID } from 'crypto';
import type { Knex } from 'knex';
import type { KnexService } from '../../knex';
import { getErrorMessage } from '../../../shared/utils/error.util';
import type {
  MySqlBootstrapSnapshotContext,
  MySqlBootstrapSnapshotRecoveryResult,
} from '../types/mysql-bootstrap-snapshot.types';

const TRANSACTION_TABLE = 'system_bootstrap_transactions';
const SNAPSHOT_TABLE = 'system_bootstrap_snapshots';
const BACKUP_PREFIX = 'system_bootstrap_backup_';
const ADVISORY_LOCK_NAME = 'enfyra:bootstrap:snapshot';
const RUNTIME_FENCE_TABLE = 'system_runtime_write_fence';
const RUNTIME_WRITER_TABLE = 'system_runtime_active_writes';

interface BootstrapSnapshotEntry {
  txId: string;
  tableName: string;
  backupTableName: string;
  createSql: string;
  columnsJson: string;
  rowCount: number | string | null;
  ordinal: number;
}

type SnapshotRunPhase = 'planning' | 'running' | 'committing' | 'committed';

export class MySqlBootstrapSnapshotService {
  private readonly knexService: KnexService;

  constructor(deps: { knexService: KnexService }) {
    this.knexService = deps.knexService;
  }

  async recoverPending(): Promise<MySqlBootstrapSnapshotRecoveryResult> {
    const knex = this.knexService.getKnex({ skipMetadataHooks: true });
    return this.withAdvisoryLock(knex, (connection) =>
      this.recoverPendingLocked(knex, connection),
    );
  }

  private async recoverPendingLocked(
    knex: Knex,
    connection?: any,
  ): Promise<MySqlBootstrapSnapshotRecoveryResult> {
    await this.ensureJournalTables(knex);
    const rolledBackMutationIds = new Set<string>();
    const planning = await knex(TRANSACTION_TABLE)
      .where({ status: 'planning' })
      .orderBy('createdAt', 'asc');
    for (const transaction of planning) {
      if (transaction.mutationId) {
        rolledBackMutationIds.add(String(transaction.mutationId));
      }
      await this.cleanup(knex, transaction.txId);
      await knex(TRANSACTION_TABLE).where({ txId: transaction.txId }).update({
        status: 'rolled_back',
        updatedAt: new Date(),
      });
    }

    const pending = await knex(TRANSACTION_TABLE)
      .whereIn('status', ['running', 'rolling_back'])
      .orderBy('createdAt', 'asc');
    const recoveryErrors: string[] = [];
    for (const transaction of pending) {
      if (transaction.mutationId) {
        rolledBackMutationIds.add(String(transaction.mutationId));
      }
      try {
        await this.restore(knex, transaction.txId, connection);
      } catch (error) {
        recoveryErrors.push(`${transaction.txId}: ${getErrorMessage(error)}`);
      }
    }

    const terminal = await knex(TRANSACTION_TABLE)
      .whereIn('status', ['committed', 'rolled_back'])
      .select('txId');
    for (const transaction of terminal) {
      await this.cleanup(knex, transaction.txId);
    }
    const rolledBackTerminal = await knex(TRANSACTION_TABLE)
      .where({ status: 'rolled_back' })
      .whereNotNull('mutationId')
      .select('mutationId');
    for (const transaction of rolledBackTerminal) {
      rolledBackMutationIds.add(String(transaction.mutationId));
    }
    if (recoveryErrors.length > 0) {
      throw new Error(
        `MySQL bootstrap snapshot recovery failed for ${recoveryErrors.length} pending transaction(s): ${recoveryErrors.join('; ')}`,
      );
    }
    return { rolledBackMutationIds: [...rolledBackMutationIds].sort() };
  }

  async run<T>(
    callback: () => Promise<T>,
    context: MySqlBootstrapSnapshotContext = {},
  ): Promise<T> {
    const knex = this.knexService.getKnex({ skipMetadataHooks: true });
    return this.withAdvisoryLock(knex, (connection) =>
      this.runLocked(knex, callback, context, connection),
    );
  }

  private async runLocked<T>(
    knex: Knex,
    callback: () => Promise<T>,
    context: MySqlBootstrapSnapshotContext,
    connection?: any,
  ): Promise<T> {
    await this.ensureJournalTables(knex);
    await this.recoverPendingLocked(knex, connection);

    const isScopedRuntime = Boolean(context.runtimeContract?.context);
    const txId = isScopedRuntime
      ? `runtime-${randomUUID()}`
      : `bootstrap-${randomUUID()}`;
    await knex(TRANSACTION_TABLE).insert({
      txId,
      mutationId: context.mutationId ?? null,
      status: 'planning',
      snapshotTableCount: null,
      errorMessage: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    let phase: SnapshotRunPhase = 'planning';
    try {
      await this.capture(knex, txId, context);
      await knex(TRANSACTION_TABLE).where({ txId }).update({
        status: 'running',
        updatedAt: new Date(),
      });
      phase = 'running';
      const result = await callback();
      phase = 'committing';
      await knex(TRANSACTION_TABLE).where({ txId }).update({
        status: 'committed',
        updatedAt: new Date(),
      });
      phase = 'committed';
      await this.cleanup(knex, txId);
      return result;
    } catch (error) {
      if (phase === 'planning') {
        await this.cleanup(knex, txId);
        await knex(TRANSACTION_TABLE)
          .where({ txId })
          .update({
            status: 'rolled_back',
            errorMessage: getErrorMessage(error).slice(0, 4000),
            updatedAt: new Date(),
          });
        throw error;
      }
      if (phase === 'committed') {
        throw error;
      }
      if (phase === 'committing') {
        const transaction = await knex(TRANSACTION_TABLE)
          .where({ txId })
          .first('status');
        if (!transaction || transaction.status === 'committed') {
          throw error;
        }
      }
      await knex(TRANSACTION_TABLE)
        .where({ txId })
        .update({
          status: 'rolling_back',
          errorMessage: getErrorMessage(error).slice(0, 4000),
          updatedAt: new Date(),
        });
      await this.restore(knex, txId, connection);
      if (error && typeof error === 'object') {
        (error as any).mysqlSnapshotRestored = true;
      }
      throw error;
    }
  }

  private async withAdvisoryLock<T>(
    knex: Knex,
    callback: (connection: any) => Promise<T>,
  ): Promise<T> {
    const connection = await knex.client.acquireConnection();
    try {
      const [rows] = await connection
        .promise()
        .query('SELECT GET_LOCK(?, ?) AS acquired', [ADVISORY_LOCK_NAME, 120]);
      if (Number(rows?.[0]?.acquired) !== 1) {
        throw new Error('Timed out acquiring MySQL bootstrap snapshot lock');
      }
      return await callback(connection);
    } finally {
      try {
        await connection
          .promise()
          .query('SELECT RELEASE_LOCK(?)', [ADVISORY_LOCK_NAME]);
      } finally {
        await knex.client.releaseConnection(connection);
      }
    }
  }

  private async ensureJournalTables(knex: Knex): Promise<void> {
    if (!(await knex.schema.hasTable(TRANSACTION_TABLE))) {
      try {
        await knex.schema.createTable(TRANSACTION_TABLE, (table) => {
          table.string('txId', 64).primary();
          table.string('mutationId', 128).nullable().index();
          table.string('status', 32).notNullable();
          table.integer('snapshotTableCount').nullable();
          table.text('errorMessage').nullable();
          table.timestamp('createdAt').notNullable();
          table.timestamp('updatedAt').notNullable();
        });
      } catch (error: any) {
        if (error?.code !== 'ER_TABLE_EXISTS_ERROR') throw error;
      }
    }
    if (!(await knex.schema.hasColumn(TRANSACTION_TABLE, 'mutationId'))) {
      try {
        await knex.schema.alterTable(TRANSACTION_TABLE, (table) => {
          table.string('mutationId', 128).nullable().index();
        });
      } catch (error: any) {
        if (error?.code !== 'ER_DUP_FIELDNAME') throw error;
      }
    }
    if (!(await knex.schema.hasTable(SNAPSHOT_TABLE))) {
      try {
        await knex.schema.createTable(SNAPSHOT_TABLE, (table) => {
          table.increments('id').primary();
          table.string('txId', 64).notNullable().index();
          table.string('tableName', 64).notNullable();
          table.string('backupTableName', 64).notNullable().unique();
          table.text('createSql', 'longtext').notNullable();
          table.text('columnsJson', 'longtext').notNullable();
          table.bigInteger('rowCount').nullable();
          table.integer('ordinal').notNullable();
          table.unique(['txId', 'tableName']);
        });
      } catch (error: any) {
        if (error?.code !== 'ER_TABLE_EXISTS_ERROR') throw error;
      }
    }
    if (
      !(await knex.schema.hasColumn(TRANSACTION_TABLE, 'snapshotTableCount'))
    ) {
      try {
        await knex.schema.alterTable(TRANSACTION_TABLE, (table) => {
          table.integer('snapshotTableCount').nullable();
        });
      } catch (error: any) {
        if (error?.code !== 'ER_DUP_FIELDNAME') throw error;
      }
    }
    if (!(await knex.schema.hasColumn(TRANSACTION_TABLE, 'runtimeCreatedTablesJson'))) {
      await knex.schema.alterTable(TRANSACTION_TABLE, table => {
        table.text('runtimeCreatedTablesJson', 'longtext').nullable();
      });
    }
    if (!(await knex.schema.hasColumn(SNAPSHOT_TABLE, 'rowCount'))) {
      try {
        await knex.schema.alterTable(SNAPSHOT_TABLE, (table) => {
          table.bigInteger('rowCount').nullable();
        });
      } catch (error: any) {
        if (error?.code !== 'ER_DUP_FIELDNAME') throw error;
      }
    }
  }

  private async capture(
    knex: Knex,
    txId: string,
    context: MySqlBootstrapSnapshotContext = {},
  ): Promise<void> {
    const tableNames = context.runtimeContract?.context
      ? await this.resolveRuntimeScopedTables(knex, context.runtimeContract)
      : await this.listApplicationTables(knex);
    let runtimeCreatedTablesJson: string | null = null;
    if (context.runtimeContract?.context) {
      const existingTables = new Set(await this.listApplicationTables(knex));
      const target = context.runtimeContract.context.target;
      const candidates = [
        target?.name,
        ...(target?.relations ?? []).map(relation => relation.junctionTableName),
      ];
      runtimeCreatedTablesJson = JSON.stringify([
        ...new Set(candidates.filter(
          (name): name is string =>
            typeof name === 'string' &&
            /^[a-z0-9_]+$/.test(name) &&
            !name.startsWith('system_') &&
            !existingTables.has(name),
        )),
      ].sort());
    }
    await knex(TRANSACTION_TABLE).where({ txId }).update({
      snapshotTableCount: tableNames.length,
      runtimeCreatedTablesJson,
      updatedAt: new Date(),
    });
    const writableColumnsByTable = await this.readAllWritableColumns(
      knex,
      tableNames,
    );
    for (const [ordinal, tableName] of tableNames.entries()) {
      const createSql = await this.readCreateTableSql(knex, tableName);
      const columns = writableColumnsByTable.get(tableName) ?? [];
      const rowCount = await this.readTableRowCount(knex, tableName);
      const backupTableName = this.getBackupTableName(txId, tableName, ordinal);
      await knex(SNAPSHOT_TABLE).insert({
        txId,
        tableName,
        backupTableName,
        createSql,
        columnsJson: JSON.stringify(columns),
        rowCount,
        ordinal,
      });
      await knex.raw('CREATE TABLE ?? LIKE ??', [backupTableName, tableName]);
      if (columns.length > 0 && rowCount > 0) {
        await knex.raw('INSERT INTO ?? (??) SELECT ?? FROM ??', [
          backupTableName,
          columns,
          columns,
          tableName,
        ]);
      }
      const backupRowCount =
        rowCount === 0
          ? 0
          : await this.readTableRowCount(knex, backupTableName);
      if (backupRowCount !== rowCount) {
        throw new Error(
          `MySQL bootstrap snapshot row count mismatch for '${tableName}': expected ${rowCount}, captured ${backupRowCount}`,
        );
      }
    }
  }

  private async resolveRuntimeScopedTables(
    knex: Knex,
    contract: NonNullable<MySqlBootstrapSnapshotContext['runtimeContract']>,
  ): Promise<string[]> {
    const allTables = new Set(await this.listApplicationTables(knex));
    const candidates = new Set<string>([
      'enfyra_table',
      'enfyra_column',
      'enfyra_relation',
      'enfyra_migration_journal',
    ]);
    const ctx = contract.context;
    const physicalOwners = new Set<string>();
    for (const table of [ctx.source, ctx.target]) {
      if (table?.name) {
        candidates.add(table.name);
        physicalOwners.add(table.name);
      }
      for (const relation of table?.relations ?? []) {
        if (relation.junctionTableName) candidates.add(relation.junctionTableName);
        if (relation.targetTableName) candidates.add(relation.targetTableName);
      }
    }
    if (physicalOwners.size > 0) {
      const names = [...physicalOwners];
      const [incoming] = await knex.raw(
        `SELECT DISTINCT TABLE_NAME AS tableName
           FROM information_schema.KEY_COLUMN_USAGE
          WHERE TABLE_SCHEMA = DATABASE()
            AND REFERENCED_TABLE_SCHEMA = DATABASE()
            AND REFERENCED_TABLE_NAME IN (${names.map(() => '?').join(', ')})`,
        names,
      );
      for (const row of incoming) candidates.add(String(row.tableName));
    }
    const isUpdate = ctx.operation === 'update';
    const tableRenamed =
      Boolean(ctx.source?.name && ctx.target?.name) &&
      ctx.source?.name !== ctx.target?.name;

    if (!isUpdate || ctx.diff.policyMetadataChanged !== false) {
      candidates.add('enfyra_field_permission');
      candidates.add('enfyra_column_rule');
      candidates.add('j_c72a28fd6494');
      candidates.add('enfyra_field_permission_allowedUsers_enfyra_user');
    }
    if (!isUpdate || tableRenamed) {
      candidates.add('enfyra_route');
      candidates.add('enfyra_route_method_config');
      candidates.add('enfyra_route_handler');
      candidates.add('enfyra_graphql');
    } else if (ctx.source?.graphqlEnabled !== ctx.target?.graphqlEnabled) {
      candidates.add('enfyra_graphql');
    }

    return [...candidates].filter((name) => allTables.has(name)).sort();
  }

  private async restore(
    knex: Knex,
    txId: string,
    connection?: any,
  ): Promise<void> {
    const entries = (await knex(SNAPSHOT_TABLE)
      .where({ txId })
      .orderBy('ordinal', 'asc')) as BootstrapSnapshotEntry[];
    const originalNames = new Set(entries.map((entry) => entry.tableName));
    const activeConnection =
      connection ?? (await knex.client.acquireConnection());
    const ownsConnection = connection == null;
    const query = async (sql: string, bindings: any[] = []) =>
      activeConnection.promise().query(sql, bindings);
    const escapeId = (value: string) => activeConnection.escapeId(value);
    let foreignKeyChecksDisabled = false;
    try {
      const runtimeCreatedTables = await this.assertSnapshotRestorable(
        activeConnection,
        txId,
        entries,
        query,
        escapeId,
      );
      const isScopedRuntime = txId.startsWith('runtime-');
      const currentTables = isScopedRuntime
        ? [...new Set([...entries.map((entry) => entry.tableName), ...runtimeCreatedTables])]
        : await this.listApplicationTablesOnConnection(activeConnection);

      await query('SET FOREIGN_KEY_CHECKS = 0');
      foreignKeyChecksDisabled = true;
      for (const tableName of [...currentTables].reverse()) {
        await query(`DROP TABLE IF EXISTS ${escapeId(tableName)}`);
      }
      for (const entry of entries) {
        await query(entry.createSql);
      }
      for (const entry of entries) {
        const [backupRows] = await query(
          `SELECT 1 FROM information_schema.TABLES
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? LIMIT 1`,
          [entry.backupTableName],
        );
        if (!(backupRows as any[]).length) {
          throw new Error(
            `MySQL bootstrap snapshot '${txId}' lost backup '${entry.backupTableName}' during restore`,
          );
        }
        const columns = JSON.parse(entry.columnsJson) as string[];
        if (columns.length > 0) {
          const escapedColumns = columns.map(escapeId).join(', ');
          await query(
            `INSERT INTO ${escapeId(entry.tableName)} (${escapedColumns}) ` +
              `SELECT ${escapedColumns} FROM ${escapeId(entry.backupTableName)}`,
          );
        }
      }
      if (!isScopedRuntime) {
        const remaining =
          await this.listApplicationTablesOnConnection(activeConnection);
        for (const tableName of remaining) {
          if (!originalNames.has(tableName)) {
            await query(`DROP TABLE IF EXISTS ${escapeId(tableName)}`);
          }
        }
      }
    } finally {
      try {
        if (foreignKeyChecksDisabled) {
          await query('SET FOREIGN_KEY_CHECKS = 1');
        }
      } finally {
        if (ownsConnection) {
          await knex.client.releaseConnection(activeConnection);
        }
      }
    }

    await knex(TRANSACTION_TABLE).where({ txId }).update({
      status: 'rolled_back',
      updatedAt: new Date(),
    });
    await this.cleanup(knex, txId);
  }

  private async listApplicationTablesOnConnection(
    connection: any,
  ): Promise<string[]> {
    const [rows] = await connection.promise().query(
      `SELECT TABLE_NAME AS tableName
       FROM information_schema.TABLES
       WHERE TABLE_SCHEMA = DATABASE()
         AND TABLE_TYPE = 'BASE TABLE'
       ORDER BY TABLE_NAME`,
    );
    return (rows ?? [])
      .map((row: any) => String(row.tableName ?? row.TABLE_NAME))
      .filter(
        (tableName: string) =>
          tableName !== TRANSACTION_TABLE &&
          tableName !== SNAPSHOT_TABLE &&
          tableName !== RUNTIME_FENCE_TABLE &&
          tableName !== RUNTIME_WRITER_TABLE &&
          !tableName.startsWith(BACKUP_PREFIX),
      );
  }

  private async cleanup(knex: Knex, txId: string): Promise<void> {
    const entries = (await knex(SNAPSHOT_TABLE)
      .where({ txId })
      .select('backupTableName')) as Array<{ backupTableName: string }>;
    for (const entry of entries) {
      await knex.schema.dropTableIfExists(entry.backupTableName);
    }
    await knex(SNAPSHOT_TABLE).where({ txId }).delete();
  }

  private async listApplicationTables(knex: Knex): Promise<string[]> {
    const result = await knex.raw(
      `SELECT TABLE_NAME AS tableName
       FROM information_schema.TABLES
       WHERE TABLE_SCHEMA = DATABASE()
         AND TABLE_TYPE = 'BASE TABLE'
       ORDER BY TABLE_NAME`,
    );
    const rows = Array.isArray(result) ? result[0] : result.rows;
    return (rows ?? [])
      .map((row: any) => String(row.tableName ?? row.TABLE_NAME))
      .filter(
        (tableName: string) =>
          tableName !== TRANSACTION_TABLE &&
          tableName !== SNAPSHOT_TABLE &&
          tableName !== RUNTIME_FENCE_TABLE &&
          tableName !== RUNTIME_WRITER_TABLE &&
          !tableName.startsWith(BACKUP_PREFIX),
      );
  }

  private async readCreateTableSql(
    knex: Knex,
    tableName: string,
  ): Promise<string> {
    const result = await knex.raw('SHOW CREATE TABLE ??', [tableName]);
    const rows = Array.isArray(result) ? result[0] : result.rows;
    const row = rows?.[0] ?? {};
    const createSql = row['Create Table'] ?? row['CREATE TABLE'];
    if (!createSql) {
      throw new Error(`Cannot capture CREATE TABLE for ${tableName}`);
    }
    return String(createSql);
  }

  private async readAllWritableColumns(
    knex: Knex,
    tableNames: string[],
  ): Promise<Map<string, string[]>> {
    const map = new Map<string, string[]>();
    if (tableNames.length === 0) return map;
    const result = await knex.raw(
      `SELECT TABLE_NAME AS tableName, COLUMN_NAME AS columnName, EXTRA AS extra,
              GENERATION_EXPRESSION AS generationExpression
       FROM information_schema.COLUMNS
       WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (${tableNames.map(() => '?').join(', ')})
       ORDER BY TABLE_NAME, ORDINAL_POSITION`,
      tableNames,
    );
    const rows = Array.isArray(result) ? result[0] : result.rows;
    for (const row of rows ?? []) {
      const extra = String(row.extra ?? row.EXTRA ?? '');
      const generationExpression = String(
        row.generationExpression ?? row.GENERATION_EXPRESSION ?? '',
      ).trim();
      if (
        generationExpression ||
        /(?:^|\s)(?:virtual|stored)\s+generated(?:\s|$)/i.test(extra)
      ) {
        continue;
      }
      const tableName = String(row.tableName ?? row.TABLE_NAME);
      const columnName = String(row.columnName ?? row.COLUMN_NAME);
      const list = map.get(tableName) ?? [];
      list.push(columnName);
      map.set(tableName, list);
    }
    return map;
  }

  private async readTableRowCount(
    knex: Knex,
    tableName: string,
  ): Promise<number> {
    const result = await knex.raw('SELECT COUNT(*) AS rowCount FROM ??', [
      tableName,
    ]);
    const rows = Array.isArray(result) ? result[0] : result.rows;
    const rowCount = Number(rows?.[0]?.rowCount ?? rows?.[0]?.ROW_COUNT);
    if (!Number.isSafeInteger(rowCount) || rowCount < 0) {
      throw new Error(`Cannot attest row count for MySQL table '${tableName}'`);
    }
    return rowCount;
  }

  private async assertSnapshotRestorable(
    connection: any,
    txId: string,
    entries: BootstrapSnapshotEntry[],
    query: (sql: string, bindings?: any[]) => Promise<any>,
    escapeId: (value: string) => string,
  ): Promise<string[]> {
    const [transactionRows] = await query(
      `SELECT snapshotTableCount, runtimeCreatedTablesJson FROM ${escapeId(TRANSACTION_TABLE)} WHERE txId = ? LIMIT 1`,
      [txId],
    );
    const expectedTableCount = Number(
      transactionRows?.[0]?.snapshotTableCount ??
        transactionRows?.[0]?.SNAPSHOT_TABLE_COUNT,
    );
    if (!Number.isSafeInteger(expectedTableCount) || expectedTableCount < 0) {
      throw new Error(
        `MySQL bootstrap snapshot '${txId}' has no complete table-count attestation`,
      );
    }
    if (entries.length !== expectedTableCount) {
      throw new Error(
        `MySQL bootstrap snapshot '${txId}' is incomplete: expected ${expectedTableCount} table(s), found ${entries.length}`,
      );
    }

    let runtimeCreatedTables: string[] = [];
    if (txId.startsWith('runtime-')) {
      const raw = transactionRows?.[0]?.runtimeCreatedTablesJson;
      let parsed: unknown;
      try {
        parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
      } catch {
        throw new Error(`MySQL runtime snapshot '${txId}' has invalid created-table metadata`);
      }
      if (!Array.isArray(parsed) || parsed.some(name => typeof name !== 'string' || !/^[a-z0-9_]+$/.test(name) || name.startsWith('system_') || entries.some(entry => entry.tableName === name))) {
        throw new Error(`MySQL runtime snapshot '${txId}' has invalid created-table metadata`);
      }
      runtimeCreatedTables = parsed;
    }
    for (const entry of entries) {
      let columns: unknown;
      try {
        columns = JSON.parse(entry.columnsJson);
      } catch {
        throw new Error(
          `MySQL bootstrap snapshot '${txId}' has invalid column metadata for '${entry.tableName}'`,
        );
      }
      if (
        !Array.isArray(columns) ||
        columns.some((column) => typeof column !== 'string' || !column)
      ) {
        throw new Error(
          `MySQL bootstrap snapshot '${txId}' has invalid column metadata for '${entry.tableName}'`,
        );
      }

      const [backupRows] = await query(
        `SELECT 1 FROM information_schema.TABLES
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? LIMIT 1`,
        [entry.backupTableName],
      );
      if (!backupRows?.length) {
        throw new Error(
          `MySQL bootstrap snapshot '${txId}' is missing backup '${entry.backupTableName}'`,
        );
      }

      const [columnRows] = await query(
        `SELECT COLUMN_NAME AS columnName FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`,
        [entry.backupTableName],
      );
      const backupColumns = new Set(
        (columnRows ?? []).map((row: any) =>
          String(row.columnName ?? row.COLUMN_NAME),
        ),
      );
      const missingColumns = columns.filter(
        (column) => !backupColumns.has(column as string),
      );
      if (missingColumns.length > 0) {
        throw new Error(
          `MySQL bootstrap snapshot '${txId}' backup '${entry.backupTableName}' is missing column(s): ${missingColumns.join(', ')}`,
        );
      }

      const [rowCountRows] = await query(
        `SELECT COUNT(*) AS rowCount FROM ${escapeId(entry.backupTableName)}`,
      );
      const actualRowCount = Number(
        rowCountRows?.[0]?.rowCount ?? rowCountRows?.[0]?.ROW_COUNT,
      );
      const expectedRowCount = Number(entry.rowCount);
      if (
        !Number.isSafeInteger(expectedRowCount) ||
        expectedRowCount < 0 ||
        actualRowCount !== expectedRowCount
      ) {
        throw new Error(
          `MySQL bootstrap snapshot '${txId}' backup '${entry.backupTableName}' row-count attestation failed`,
        );
      }
    }
    return runtimeCreatedTables;
  }

  private getBackupTableName(
    txId: string,
    tableName: string,
    ordinal: number,
  ): string {
    const hash = createHash('sha256')
      .update(`${txId}:${tableName}`)
      .digest('hex')
      .slice(0, 16);
    return `${BACKUP_PREFIX}${ordinal}_${hash}`;
  }
}
