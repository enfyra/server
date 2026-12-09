import { DatabaseConfigService } from '../../../shared/services';
import type {
  KnexService,
  ReplicationManager,
  SqlPoolClusterCoordinatorService,
} from '../../../engines/knex';

export class RuntimeDbMetricsService {
  private readonly databaseConfigService: DatabaseConfigService;
  private readonly deps: {
    databaseConfigService: DatabaseConfigService;
    knexService: KnexService;
    replicationManager?: ReplicationManager;
    sqlPoolClusterCoordinatorService?: SqlPoolClusterCoordinatorService;
  };

  constructor(deps: {
    databaseConfigService: DatabaseConfigService;
    knexService: KnexService;
    replicationManager?: ReplicationManager;
    sqlPoolClusterCoordinatorService?: SqlPoolClusterCoordinatorService;
  }) {
    this.deps = deps;
    this.databaseConfigService = deps.databaseConfigService;
  }

  getDbStats() {
    if (this.databaseConfigService.isMongoDb()) {
      return { type: 'mongodb', pool: null as any };
    }
    return {
      type: this.databaseConfigService.getDbType(),
      pool:
        this.deps.replicationManager?.getPoolStats?.() ??
        this.deps.knexService?.getPoolStats?.() ??
        null,
    };
  }

  async getClusterStats() {
    if (this.databaseConfigService.isMongoDb()) return null;
    return this.deps.sqlPoolClusterCoordinatorService?.getClusterStats?.() ?? null;
  }

  getDbPoolTotals(db: any) {
    const pool = db?.pool;
    if (!pool) return { used: 0, idle: 0, available: 0, pending: 0 };
    const rows =
      pool.master || Array.isArray(pool.replicas)
        ? [
            pool.master,
            ...(pool.replicas ?? []).map((replica: any) => replica.pool),
          ]
        : [pool];

    return rows.reduce(
      (
        sum: {
          used: number;
          idle: number;
          available: number;
          pending: number;
        },
        row: any,
      ) => ({
        used: sum.used + (row?.used ?? 0),
        idle: sum.idle + (row?.idle ?? 0),
        available: sum.available + (row?.available ?? 0),
        pending: sum.pending + (row?.pending ?? 0),
      }),
      { used: 0, idle: 0, available: 0, pending: 0 },
    );
  }
}
