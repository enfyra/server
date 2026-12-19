import { Logger } from '../../../shared/logger';
import { EventEmitter2 } from 'eventemitter2';
import { createHash } from 'crypto';
import { Redis } from 'ioredis';
import {
  DatabaseConfigService,
  EnvService,
  InstanceService,
} from '../../../shared/services';
import { KnexService } from '../knex.service';
import { ReplicationManager } from './replication-manager.service';
import { parseDatabaseUri } from '../utils/uri-parser';
import { computeCoordinatedPoolMax } from '../utils/sql-pool-coordination.util';
import { resolveSqlPoolConfig } from '../utils/sql-pool-config.util';
import { CACHE_EVENTS } from '../../../shared/utils/cache-events.constants';
import {
  SQL_COORD_HEARTBEAT_MS,
  SQL_COORD_STALE_MS,
  SQL_COORD_RECONCILE_INTERVAL_MS,
  SQL_COORD_RESERVE_MIN,
  SQL_COORD_RESERVE_RATIO,
} from '../../../shared/utils/auto-scaling.constants';

export class SqlPoolClusterCoordinatorService {
  private readonly logger = new Logger(SqlPoolClusterCoordinatorService.name);
  private redis: Redis | null = null;
  private readonly zsetKey: string;
  private readonly instanceId: string;
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private reconcileTimer?: ReturnType<typeof setInterval>;
  private lastAppliedTarget = -1;
  private lastServerMaxConnections: number | null = null;
  private cachedPgMaxConnections: number | null = null;
  private lastReserveConnections: number | null = null;
  private lastReconciledAt: string | null = null;
  private clusterStatsCache: {
    expiresAt: number;
    value: {
      enabled: boolean;
      currentAppActiveCount: number;
      staleAfterMs: number;
      heartbeatIntervalMs: number;
      reconcileIntervalMs: number;
      serverMaxConnections: number | null;
      reserveConnections: number | null;
      targetPoolMax: number | null;
      lastReconciledAt: string | null;
    };
  } | null = null;
  private readonly _redis: Redis;
  private readonly databaseConfigService: DatabaseConfigService;
  private readonly instanceService: InstanceService;
  private readonly envService: EnvService;
  private readonly knexService: KnexService;
  private readonly eventEmitter: EventEmitter2;
  private readonly replicationManager: ReplicationManager | undefined;
  private readonly coordinationKeyTtlMs = Math.max(
    SQL_COORD_STALE_MS * 2,
    SQL_COORD_HEARTBEAT_MS * 5,
  );

  constructor(deps: {
    redis: Redis;
    databaseConfigService: DatabaseConfigService;
    envService: EnvService;
    instanceService: InstanceService;
    knexService: KnexService;
    eventEmitter: EventEmitter2;
    replicationManager?: ReplicationManager;
  }) {
    this._redis = deps.redis;
    this.databaseConfigService = deps.databaseConfigService;
    this.envService = deps.envService;
    this.instanceService = deps.instanceService;
    this.knexService = deps.knexService;
    this.eventEmitter = deps.eventEmitter;
    this.replicationManager = deps.replicationManager;
    this.zsetKey = `coord:sql:pool:${this.resolveDbServerHash()}:instances`;
    this.instanceId = `${this.getNodeName()}:${this.instanceService.getInstanceId()}`;
  }

  private getNodeName(): string {
    return this.envService.get('NODE_NAME') || 'enfyra';
  }

  private resolveDbServerHash(): string {
    const dbUri = this.envService.get('DB_URI');
    let host: string;
    let port: number;
    if (dbUri) {
      const parsed = parseDatabaseUri(dbUri);
      host = parsed.host;
      port = parsed.port;
    } else {
      host = 'localhost';
      port = this.databaseConfigService.isPostgres() ? 5432 : 3306;
    }
    return createHash('sha256')
      .update(`${host}:${port}`)
      .digest('hex')
      .slice(0, 12);
  }

  private isCurrentAppInstance(id: string): boolean {
    return id.startsWith(`${this.getNodeName()}:`);
  }

  async init(): Promise<void> {
    if (this.databaseConfigService.isMongoDb()) {
      return;
    }
    this.redis = this._redis;
    if (!this.redis) {
      this.logger.warn(
        'Redis unavailable; SQL pool cluster coordination skipped',
      );
      return;
    }
    void this.heartbeatOnce();
    this.heartbeatTimer = setInterval(
      () => void this.heartbeatOnce(),
      SQL_COORD_HEARTBEAT_MS,
    );
    this.eventEmitter.once(CACHE_EVENTS.SYSTEM_READY, () => {
      void this.reconcilePool();
      this.reconcileTimer = setInterval(
        () => void this.reconcilePool(),
        SQL_COORD_RECONCILE_INTERVAL_MS,
      );
    });
  }

  async onDestroy(): Promise<void> {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
    }
    if (this.reconcileTimer) {
      clearInterval(this.reconcileTimer);
    }
    if (this.redis) {
      void this.redis.zrem(this.zsetKey, this.instanceId).catch(() => {});
    }
    this.clusterStatsCache = null;
  }

  private async heartbeatOnce(): Promise<void> {
    if (!this.redis) {
      return;
    }
    try {
      const pipeline = this.redisTransaction(this.redis);
      pipeline.zadd(this.zsetKey, Date.now(), this.instanceId);
      pipeline.pexpire(this.zsetKey, this.coordinationKeyTtlMs);
      await pipeline.exec();
    } catch (e) {
      this.logger.warn(
        `Pool coordination heartbeat failed: ${(e as Error).message}`,
      );
    }
  }

  private async countActiveInstances(): Promise<number> {
    if (!this.redis) {
      return 1;
    }
    const now = Date.now();
    await this.redis.zremrangebyscore(
      this.zsetKey,
      '-inf',
      now - SQL_COORD_STALE_MS,
    );
    await this.redis.pexpire(this.zsetKey, this.coordinationKeyTtlMs);
    const n = await this.redis.zcard(this.zsetKey);
    return Math.max(1, n);
  }

  async getClusterStats(): Promise<{
    enabled: boolean;
    currentAppActiveCount: number;
    staleAfterMs: number;
    heartbeatIntervalMs: number;
    reconcileIntervalMs: number;
    serverMaxConnections: number | null;
    reserveConnections: number | null;
    targetPoolMax: number | null;
    lastReconciledAt: string | null;
  }> {
    if (this.databaseConfigService.isMongoDb() || !this.redis) {
      return {
        enabled: false,
        currentAppActiveCount: 1,
        staleAfterMs: SQL_COORD_STALE_MS,
        heartbeatIntervalMs: SQL_COORD_HEARTBEAT_MS,
        reconcileIntervalMs: SQL_COORD_RECONCILE_INTERVAL_MS,
        serverMaxConnections: null,
        reserveConnections: null,
        targetPoolMax: null,
        lastReconciledAt: null,
      };
    }

    const now = Date.now();
    if (this.clusterStatsCache && now < this.clusterStatsCache.expiresAt) {
      return this.clusterStatsCache.value;
    }

    let rows: string[] = [];
    if (typeof this.redis.pipeline === 'function') {
      const pipeline = this.redis.pipeline();
      pipeline.zremrangebyscore(this.zsetKey, '-inf', now - SQL_COORD_STALE_MS);
      pipeline.pexpire(this.zsetKey, this.coordinationKeyTtlMs);
      pipeline.zrange(this.zsetKey, 0, -1, 'WITHSCORES');
      const results = await pipeline.exec();
      const zrangeResult = results?.[2]?.[1];
      rows = Array.isArray(zrangeResult) ? (zrangeResult as string[]) : [];
    } else {
      await this.redis.zremrangebyscore(
        this.zsetKey,
        '-inf',
        now - SQL_COORD_STALE_MS,
      );
      await this.redis.pexpire(this.zsetKey, this.coordinationKeyTtlMs);
      rows = await this.redis.zrange(this.zsetKey, 0, -1, 'WITHSCORES');
    }
    let currentAppActiveCount = 0;
    for (let i = 0; i < rows.length; i += 2) {
      const id = rows[i];
      const score = Number(rows[i + 1]);
      if (!id || !Number.isFinite(score)) continue;
      if (this.isCurrentAppInstance(id)) currentAppActiveCount++;
    }

    const value = {
      enabled: true,
      currentAppActiveCount: Math.max(1, currentAppActiveCount),
      staleAfterMs: SQL_COORD_STALE_MS,
      heartbeatIntervalMs: SQL_COORD_HEARTBEAT_MS,
      reconcileIntervalMs: SQL_COORD_RECONCILE_INTERVAL_MS,
      serverMaxConnections: this.lastServerMaxConnections,
      reserveConnections: this.lastReserveConnections,
      targetPoolMax:
        this.lastAppliedTarget >= 0 ? this.lastAppliedTarget : null,
      lastReconciledAt: this.lastReconciledAt,
    };
    this.clusterStatsCache = { expiresAt: now + 5000, value };
    return value;
  }

  private async fetchServerMaxConnections(): Promise<number | null> {
    try {
      if (this.databaseConfigService.isPostgres()) {
        if (this.cachedPgMaxConnections !== null) {
          return this.cachedPgMaxConnections;
        }
        const r = await this.knexService.raw(
          `SELECT setting::int AS v FROM pg_settings WHERE name = 'max_connections'`,
        );
        const row = (r as any).rows?.[0] ?? (Array.isArray(r) ? r[0] : null);
        const v = row?.v;
        const n = typeof v === 'number' ? v : parseInt(String(v), 10);
        if (Number.isFinite(n) && n > 0) {
          this.cachedPgMaxConnections = n;
          return n;
        }
        return Number.isFinite(n) ? n : null;
      }
      if (this.databaseConfigService.isMySql()) {
        const r = await this.knexService.raw(
          `SHOW VARIABLES LIKE 'max_connections'`,
        );
        const rows = (r as any)[0] ?? (r as any).rows;
        const row = Array.isArray(rows) ? rows[0] : rows;
        const val = row?.Value ?? row?.value;
        const n = parseInt(String(val), 10);
        return Number.isFinite(n) ? n : null;
      }
    } catch (e) {
      this.logger.warn(
        `Could not read server max_connections: ${(e as Error).message}`,
      );
    }
    return null;
  }

  private async reconcilePool(): Promise<void> {
    if (!this.redis) {
      return;
    }
    if (this.databaseConfigService.isMongoDb()) {
      return;
    }
    try {
      const serverMax = await this.fetchServerMaxConnections();
      if (serverMax == null) {
        return;
      }
      const activeCount = await this.countActiveInstances();
      this.lastServerMaxConnections = serverMax;
      const reserve = Math.max(
        SQL_COORD_RESERVE_MIN,
        Math.floor(serverMax * SQL_COORD_RESERVE_RATIO),
      );
      this.lastReserveConnections = reserve;
      const poolConfig = resolveSqlPoolConfig(
        this.databaseConfigService.getDbType(),
        this.envService,
      );
      let target = computeCoordinatedPoolMax({
        serverMaxConnections: serverMax,
        activeInstanceCount: activeCount,
        reserveConnections: reserve,
        maxPoolPerInstance: poolConfig.max,
      });
      if (this.replicationManager) {
        const replicaTotal = this.replicationManager.getReplicaStats().total;
        const minPerProcess = replicaTotal === 0 ? 1 : 1 + replicaTotal;
        target = Math.max(minPerProcess, target);
      }
      if (target === this.lastAppliedTarget) {
        this.lastReconciledAt = new Date().toISOString();
        return;
      }
      this.lastAppliedTarget = target;
      this.lastReconciledAt = new Date().toISOString();
      if (
        this.replicationManager &&
        this.knexService.coordinatesPoolViaReplication()
      ) {
        this.replicationManager.applyCoordinatedTotalPoolMax(target);
      } else {
        this.knexService.applyCoordinatedPoolMax(target);
      }
    } catch (e) {
      this.logger.warn(
        `Pool coordination reconcile failed: ${(e as Error).message}`,
      );
    }
  }

  private redisTransaction(redis: Redis): ReturnType<Redis['pipeline']> {
    const client = redis as Redis & {
      multi?: () => ReturnType<Redis['pipeline']>;
    };
    return typeof client.multi === 'function'
      ? client.multi()
      : redis.pipeline();
  }
}
