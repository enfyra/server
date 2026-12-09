import { Logger } from '../../../shared/logger';
import type { Knex } from 'knex';
import { parseDatabaseUri } from '../../knex/utils/uri-parser';
import { registerPgDateTypeParser } from '../../../shared/utils/temporal-write.util';
import { SQL_ACQUIRE_TIMEOUT_MS } from '../../../shared/utils/auto-scaling.constants';
import { resolveSqlPoolConfig } from '../utils/sql-pool-config.util';
import { splitSqlPoolAcrossReplication } from '../utils/sql-pool-coordination.util';
import {
  MYSQL_DRIVER_TIMEZONE,
  applyMySqlSessionTimeZone,
  parseMySqlUtcTemporal,
} from '../utils/sql-temporal-contract.util';
import { DatabaseConfigService, EnvService } from '../../../shared/services';
import { LifecycleAware } from '../../../shared/interfaces/lifecycle-aware.interface';

export interface ReplicaNode {
  knex: Knex;
  uri: string;
  isHealthy: boolean;
  errorCount: number;
  lastErrorTime?: number;
  connectionCount: number;
}

export class ReplicationManager implements LifecycleAware {
  private masterKnex!: Knex;
  private replicaNodes: ReplicaNode[] = [];
  private currentReplicaIndex = 0;
  private readonly logger = new Logger(ReplicationManager.name);
  private readonly dbType: string;
  private healthCheckInterval?: NodeJS.Timeout;

  private readonly databaseConfigService: DatabaseConfigService;
  private readonly envService: EnvService;

  constructor(deps: {
    databaseConfigService: DatabaseConfigService;
    envService: EnvService;
  }) {
    this.databaseConfigService = deps.databaseConfigService;
    this.envService = deps.envService;
    this.dbType = this.databaseConfigService.getDbType();
  }

  async init(): Promise<void> {
    if (this.databaseConfigService.isMongoDb()) {
      return;
    }
    if (this.dbType === 'postgres') {
      registerPgDateTypeParser();
    }
    const DB_URI = this.envService.get('DB_URI');
    if (!DB_URI) {
      throw new Error('DB_URI is required');
    }
    const replicaUris = this.envService.get('DB_REPLICA_URIS');
    const replicaCount = replicaUris
      ? replicaUris
          .split(',')
          .map((uri) => uri.trim())
          .filter(Boolean).length
      : 0;
    const poolConfig = resolveSqlPoolConfig(this.dbType, this.envService);
    const split = splitSqlPoolAcrossReplication({
      totalMax: Math.max(poolConfig.max, 1 + replicaCount),
      totalMin: poolConfig.min,
      replicaCount,
    });
    const masterPoolMin = split.masterMin;
    const masterPoolMax = split.masterMax;
    const replicaPoolMin = split.replicaMin;
    const replicaPoolMax = split.replicaMax;
    const masterConfig = parseDatabaseUri(DB_URI);
    this.masterKnex = await this.createKnexInstance(
      masterConfig,
      masterPoolMin,
      masterPoolMax,
    );
    try {
      await this.masterKnex.raw('SELECT 1');
    } catch (error) {
      this.logger.error('Failed to establish master connection:', error);
      throw error;
    }
    if (replicaUris) {
      const uris = replicaUris
        .split(',')
        .map((uri) => uri.trim())
        .filter(Boolean);
      for (const uri of uris) {
        try {
          const replicaConfig = parseDatabaseUri(uri);
          const replicaKnex = await this.createKnexInstance(
            replicaConfig,
            replicaPoolMin,
            replicaPoolMax,
          );
          await replicaKnex.raw('SELECT 1');
          this.replicaNodes.push({
            knex: replicaKnex,
            uri,
            isHealthy: true,
            errorCount: 0,
            connectionCount: 0,
          });
        } catch (error) {}
      }
      if (this.replicaNodes.length > 0) {
        this.startHealthCheck();
      }
    }
  }

  async onDestroy(): Promise<void> {
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
    }
    const destroyTasks: Promise<void>[] = [];
    for (const node of this.replicaNodes) {
      destroyTasks.push(
        node.knex.destroy().catch((error) => {
          this.logger.error(`Error destroying replica: ${node.uri}`, error);
        }),
      );
    }
    if (this.masterKnex) {
      destroyTasks.push(
        this.masterKnex.destroy().catch((error) => {
          this.logger.error('Error destroying master connection', error);
        }),
      );
    }
    await Promise.all(destroyTasks);
  }

  private async createKnexInstance(
    config: {
      host: string;
      port: number;
      user: string;
      password: string;
      database: string;
      filename?: string;
    },
    poolMinSize: number,
    poolMaxSize: number,
  ): Promise<Knex> {
    const isPostgres = this.dbType === 'postgres';
    const knexMod = await import('knex');
    const knex = knexMod.knex ?? knexMod.default;
    return knex({
      client: isPostgres ? 'pg' : 'mysql2',
      connection: {
        host: config.host,
        port: config.port,
        user: config.user,
        password: config.password,
        database: config.database,
        ...(isPostgres ? {} : { timezone: MYSQL_DRIVER_TIMEZONE }),
        typeCast: (field: any, next: any) => {
          // With the session and driver pinned to UTC, MySQL hands back a UTC wall
          // clock with no offset in the text. Reading it as a Date here keeps the
          // value on the instant it stores, matching what PostgreSQL returns for
          // `TIMESTAMPTZ`; a plain string would be re-parsed in the host zone by
          // every caller that builds a Date from it.
          if (field.type === 'DATETIME' || field.type === 'TIMESTAMP') {
            return parseMySqlUtcTemporal(field.string());
          }
          // A residual `DATE` column carries a calendar day rather than an instant,
          // so it stays the plain date string.
          if (field.type === 'DATE') {
            return field.string();
          }
          if (field.type === 'LONGLONG') {
            return field.string();
          }
          if (field.type === 'TINY' && field.length === 1) {
            const val = field.string();
            return val === null ? null : val === '1';
          }
          return next();
        },
      },
      useNullAsDefault: false,
      pool: {
        min: poolMinSize,
        max: poolMaxSize,
        ...(isPostgres
          ? {}
          : {
              afterCreate: (
                connection: any,
                done: (error: unknown, connection?: any) => void,
              ) => applyMySqlSessionTimeZone(connection, done),
            }),
      },
      acquireConnectionTimeout: SQL_ACQUIRE_TIMEOUT_MS,
      debug: false,
    });
  }

  applyCoordinatedTotalPoolMax(totalMax: number): void {
    const replicaCount = this.replicaNodes.length;
    const minTotal = replicaCount === 0 ? 1 : 1 + replicaCount;
    const total = Math.max(minTotal, Math.max(1, Math.trunc(totalMax)));
    const poolConfig = resolveSqlPoolConfig(this.dbType, this.envService);
    const coordinatedMin = Math.min(poolConfig.min, total);
    const split = splitSqlPoolAcrossReplication({
      totalMax: total,
      totalMin: coordinatedMin,
      replicaCount,
    });
    if (replicaCount === 0) {
      this.applyPoolLimits(this.masterKnex, split.masterMin, split.masterMax);
      this.logger.log(
        `SQL pool coordinated (replication): totalMax=${total} masterOnly`,
      );
      return;
    }
    this.applyPoolLimits(this.masterKnex, split.masterMin, split.masterMax);
    for (const node of this.replicaNodes) {
      this.applyPoolLimits(node.knex, split.replicaMin, split.replicaMax);
    }
    this.logger.log(
      `SQL pool coordinated (replication): totalMax=${total} master=${split.masterMax} replicaEach=${split.replicaMax}`,
    );
  }

  private applyPoolLimits(instance: Knex, min: number, max: number): void {
    const pool = instance.client.pool;
    const used = typeof pool?.numUsed === 'function' ? pool.numUsed() : '?';
    const idle = typeof pool?.numFree === 'function' ? pool.numFree() : '?';
    const pending =
      typeof pool?.numPendingAcquires === 'function'
        ? pool.numPendingAcquires()
        : '?';
    const currentMax = typeof pool?.max === 'number' ? pool.max : '?';
    const available =
      typeof currentMax === 'number' &&
      typeof used === 'number' &&
      typeof pending === 'number'
        ? Math.max(0, currentMax - used - pending)
        : '?';
    this.logger.debug(
      `Pool before resize: used=${used} available=${available} idle=${idle} pending=${pending} max=${currentMax}`,
    );
    const p = pool as { min: number; max: number };
    const M = Math.max(1, max);
    const m = Math.max(0, Math.min(min, M));
    p.min = m;
    p.max = M;
  }

  private readPoolStats(instance: Knex) {
    const pool = instance?.client?.pool;
    if (!pool) return null;
    const used = typeof pool.numUsed === 'function' ? pool.numUsed() : 0;
    const idle = typeof pool.numFree === 'function' ? pool.numFree() : 0;
    const pending =
      typeof pool.numPendingAcquires === 'function'
        ? pool.numPendingAcquires()
        : 0;
    const max = typeof pool.max === 'number' ? pool.max : null;
    const available = max == null ? idle : Math.max(0, max - used - pending);
    return {
      used,
      idle,
      available,
      pending,
      min: typeof pool.min === 'number' ? pool.min : null,
      max,
    };
  }

  getPoolStats() {
    return {
      master: this.masterKnex ? this.readPoolStats(this.masterKnex) : null,
      replicas: this.replicaNodes.map((node) => ({
        healthy: node.isHealthy,
        errorCount: node.errorCount,
        connectionCount: node.connectionCount,
        pool: this.readPoolStats(node.knex),
      })),
    };
  }

  getMasterKnex(): Knex {
    return this.masterKnex;
  }

  getReplicaKnex(): Knex {
    const readFromMaster = this.envService.get('DB_READ_FROM_MASTER') === true;
    const healthyReplicas = this.replicaNodes.filter((node) => node.isHealthy);
    if (healthyReplicas.length === 0) {
      return this.masterKnex;
    }
    if (readFromMaster) {
      const totalNodes = 1 + healthyReplicas.length;
      const currentIndex = this.currentReplicaIndex % totalNodes;
      this.currentReplicaIndex = (this.currentReplicaIndex + 1) % totalNodes;
      if (currentIndex === 0) {
        return this.masterKnex;
      }
      const replicaIndex = currentIndex - 1;
      if (replicaIndex >= healthyReplicas.length) {
        return this.masterKnex;
      }
      const selectedNode = healthyReplicas[replicaIndex];
      if (!selectedNode) return this.masterKnex;
      selectedNode.connectionCount++;
      return selectedNode.knex;
    }
    const selectedNode =
      healthyReplicas[this.currentReplicaIndex % healthyReplicas.length];
    this.currentReplicaIndex =
      (this.currentReplicaIndex + 1) % healthyReplicas.length;
    if (!selectedNode) return this.masterKnex;
    selectedNode.connectionCount++;
    return selectedNode.knex;
  }

  private startHealthCheck(): void {
    const interval =
      this.envService.get('DB_REPLICA_HEALTH_CHECK_INTERVAL') ?? 30000;
    this.healthCheckInterval = setInterval(async () => {
      for (const node of this.replicaNodes) {
        try {
          await node.knex.raw('SELECT 1');
          if (!node.isHealthy) {
            node.isHealthy = true;
            node.errorCount = 0;
          }
        } catch (error) {
          node.errorCount++;
          node.lastErrorTime = Date.now();
          if (node.isHealthy) {
            node.isHealthy = false;
          }
        }
      }
    }, interval);
  }

  getReplicaStats() {
    return {
      total: this.replicaNodes.length,
      healthy: this.replicaNodes.filter((n) => n.isHealthy).length,
      unhealthy: this.replicaNodes.filter((n) => !n.isHealthy).length,
      replicas: this.replicaNodes.map((node) => ({
        uri: node.uri.replace(/:[^:@]+@/, ':****@'),
        isHealthy: node.isHealthy,
        errorCount: node.errorCount,
        connectionCount: node.connectionCount,
      })),
    };
  }
}
