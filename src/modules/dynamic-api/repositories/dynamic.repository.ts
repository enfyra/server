import { EventEmitter2 } from 'eventemitter2';
import { QueryBuilderService } from '@enfyra/kernel';
import { RuntimeMetadataSchemaRouterService } from '../../table-management';
import { PolicyService } from '../../../domain/policy';
import { DynamicApiTableValidationService } from '../services/table-validation.service';
import { DynamicReadAuthorizationService } from '../services/dynamic-read-authorization.service';
import { DynamicMutationPreparationService } from '../services/dynamic-mutation-preparation.service';
import { DynamicMutationLifecycleService } from '../services/dynamic-mutation-lifecycle.service';
import { DynamicMutationAuthorizationService } from '../services/dynamic-mutation-authorization.service';
import { DynamicSchemaActivationService } from '../services/dynamic-schema-activation.service';
import { DynamicBatchCreationService } from '../services/dynamic-batch-creation.service';
import { DynamicRepositoryReadService } from '../services/dynamic-repository-read.service';
import { DynamicTableRouteHandlerService } from '../services/dynamic-table-route-handler.service';
import type {
  DynamicBatchCreateResult,
  DynamicMutationManyDeleteResult,
  DynamicMutationManyResult,
  DynamicMutationRuntime,
} from '../types/dynamic-mutation-lifecycle.types';
import type { DynamicReadOptions } from '../types/dynamic-read.types';
import type { DynamicLockedReadOptions } from '../types/dynamic-locked-read.types';
import type { DynamicLockedUpdateOptions, DynamicUpdateOptions } from '../types/dynamic-locked-update.types';
import { BadRequestException } from '../../../domain/exceptions';
import type { GuardValidationService } from '../services/guard-validation.service';
import type { TDynamicContext } from '../../../shared/types';
import {
  CACHE_EVENTS,
  DATA_EVENTS,
} from '../../../shared/utils/cache-events.constants';
import type { TCacheInvalidationPayload } from '../../../shared/types/cache.types';
import type {
  BcryptService,
  UserRevocationService,
} from '../../../domain/auth';
import type { FlowQueueMaintenanceService } from '../../flow';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import type { RuntimeSchemaActivationGateService } from '../../table-management';
import { TableRouteRouter } from './table-route.router';
import { deferDynamicTransactionEffect, runWithDeferredDynamicTransactionEffects } from '../../../shared/utils/dynamic-transaction-effects.util';
import { isInDynamicTransactionScope } from '../../../shared/utils/dynamic-transaction-scope.util';
import { hasRouteMethodSelections } from '../utils/route-method-selections.util';

export class DynamicRepository {
  public context: TDynamicContext;
  private tableName: string;
  private queryBuilderService: QueryBuilderService;
  private runtimeMetadataSchemaRouterService: RuntimeMetadataSchemaRouterService;
  private tableValidationService: DynamicApiTableValidationService;
  private eventEmitter: EventEmitter2;
  private runtimeRegistryService: RuntimeRegistryService;
  private tableMetadata: unknown;
  private readonly enforceFieldPermission: boolean;
  private readonly policyService: PolicyService;
  private readonly runtimeSchemaActivationGateService?: RuntimeSchemaActivationGateService;
  private readonly routeRouter: TableRouteRouter;
  private readonly readAuthorizationService: DynamicReadAuthorizationService;
  private readonly mutationPreparationService: DynamicMutationPreparationService;
  private readonly mutationLifecycleService: DynamicMutationLifecycleService;
  private _mutationAuthorizationService?: DynamicMutationAuthorizationService;
  private readonly readService: DynamicRepositoryReadService;
  private _schemaActivationService?: DynamicSchemaActivationService;
  private _batchCreationService?: DynamicBatchCreationService;

  constructor({
    context,
    tableName,
    queryBuilderService,
    runtimeMetadataSchemaRouterService,
    policyService,
    tableValidationService,
    guardValidationService,
    eventEmitter,
    userRevocationService,
    bcryptService,
    flowQueueMaintenanceService,
    runtimeRegistryService,
    enforceFieldPermission,
    runtimeSchemaActivationGateService,
    readAuthorizationService,
    mutationPreparationService,
    mutationLifecycleService,
    routeRouter,
  }: {
    context: TDynamicContext;
    tableName: string;
    queryBuilderService: QueryBuilderService;
    runtimeMetadataSchemaRouterService: RuntimeMetadataSchemaRouterService;
    policyService: PolicyService;
    tableValidationService: DynamicApiTableValidationService;
    guardValidationService: GuardValidationService;
    eventEmitter: EventEmitter2;
    fieldPermissionCacheBuilder?: unknown;
    bcryptService: BcryptService;
    flowQueueMaintenanceService?: FlowQueueMaintenanceService;
    userRevocationService?: UserRevocationService;
    runtimeRegistryService: RuntimeRegistryService;
    enforceFieldPermission?: boolean;
    runtimeSchemaActivationGateService?: RuntimeSchemaActivationGateService;
    readAuthorizationService?: DynamicReadAuthorizationService;
    mutationPreparationService?: DynamicMutationPreparationService;
    mutationLifecycleService?: DynamicMutationLifecycleService;
    routeRouter?: TableRouteRouter;
  }) {
    this.context = context;
    this.tableName = tableName;
    this.queryBuilderService = queryBuilderService;
    this.runtimeMetadataSchemaRouterService =
      runtimeMetadataSchemaRouterService;
    this.policyService = policyService;
    this.tableValidationService = tableValidationService;
    this.eventEmitter = eventEmitter;
    this.runtimeRegistryService = runtimeRegistryService;
    this.enforceFieldPermission = enforceFieldPermission === true;
    this.readAuthorizationService =
      readAuthorizationService ??
      new DynamicReadAuthorizationService({
        runtimeRegistryService,
      });
    this.mutationPreparationService =
      mutationPreparationService ?? new DynamicMutationPreparationService();
    this.mutationLifecycleService =
      mutationLifecycleService ?? new DynamicMutationLifecycleService();
    this.readService = new DynamicRepositoryReadService({
      context,
      enforceFieldPermission: this.enforceFieldPermission,
      queryBuilderService,
      readAuthorizationService: this.readAuthorizationService,
      runtimeRegistryService,
      tableName,
    });
    if (runtimeSchemaActivationGateService !== undefined) {
      this.runtimeSchemaActivationGateService =
        runtimeSchemaActivationGateService;
    }
    this.routeRouter =
      routeRouter ??
      new TableRouteRouter(
        new DynamicTableRouteHandlerService({
          bcryptService,
          ...(flowQueueMaintenanceService !== undefined
            ? { flowQueueMaintenanceService }
            : {}),
          guardValidationService,
          queryBuilderService,
          runtimeMetadataSchemaRouterService,
          ...(userRevocationService !== undefined
            ? { userRevocationService }
            : {}),
        }),
      );
  }

  private get mutationAuthorizationService(): DynamicMutationAuthorizationService {
    return (this._mutationAuthorizationService ??=
      new DynamicMutationAuthorizationService({
        context: this.context,
        enforceFieldPermission: this.enforceFieldPermission,
        policyService: this.policyService,
        queryBuilderService: this.queryBuilderService,
        runtimeRegistryService: this.runtimeRegistryService,
        tableName: this.tableName,
      }));
  }

  private get schemaActivationService(): DynamicSchemaActivationService {
    return (this._schemaActivationService ??=
      new DynamicSchemaActivationService(
        this.runtimeMetadataSchemaRouterService,
        this.runtimeSchemaActivationGateService,
        this.eventEmitter,
        this.tableName,
      ));
  }

  private get batchCreationService(): DynamicBatchCreationService {
    return (this._batchCreationService ??= new DynamicBatchCreationService(
      this.mutationPreparationService,
      this.mutationAuthorizationService,
      this.tableValidationService,
      this.routeRouter,
      this.runtimeMetadataSchemaRouterService,
      this.queryBuilderService,
    ));
  }

  async init() {
    this.tableMetadata = await this.lookupActiveTableByName(this.tableName);
  }

  private async ensureInit() {
    if (!this.tableMetadata) {
      this.tableMetadata = await this.lookupActiveTableByName(this.tableName);
    }
  }

  private async lookupActiveTableByName(
    tableName: string,
  ): Promise<unknown | null> {
    return this.runtimeRegistryService.lookupTableByName(tableName);
  }

  private getIdField(): string {
    return this.queryBuilderService.getPkField();
  }

  private getMutationRuntime(): DynamicMutationRuntime {
    return {
      assertReadAllowed: (options) => this.readService.assertReadAllowed(options),
      find: (options) => this.find(options),
      getIdField: () => this.getIdField(),
      reload: (options) => this.reload(options),
      emit: (action, ids, data) => this.emitTableMutation(action, ids, data),
    };
  }

  async find(opt: DynamicReadOptions = {}) {
    return this.readService.find(opt);
  }

  async aggregate(opt: Record<string, unknown>) {
    return this.readService.aggregate(opt);
  }

  async exists(filter?: unknown): Promise<boolean> {
    return this.readService.exists(filter);
  }

  async create(opt: {
    data: any;
    fields?: string | string[];
    batch?: boolean;
    returning?: boolean;
  }): Promise<any | DynamicBatchCreateResult> {
    await this.ensureInit();
    return this.mutationLifecycleService.create({
      runtime: this.getMutationRuntime(),
      routeRouter: this.routeRouter,
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      queryBuilderService: this.queryBuilderService,
      mutationPreparationService: this.mutationPreparationService,
      mutationAuthorizationService: this.mutationAuthorizationService,
      tableValidationService: this.tableValidationService,
      schemaActivationService: this.schemaActivationService,
      batchCreationService: this.batchCreationService,
      tableName: this.tableName,
      tableMetadata: this.tableMetadata,
      context: this.context,
      data: opt.data,
      ...(opt.fields !== undefined ? { fields: opt.fields } : {}),
      ...(opt.batch !== undefined ? { batch: opt.batch } : {}),
      ...(opt.returning !== undefined ? { returning: opt.returning } : {}),
    });
  }

  async createMany(opt: {
    data: Array<Record<string, unknown>>;
    fields?: string | string[];
  }): Promise<DynamicMutationManyResult> {
    await this.ensureInit();
    return this.mutationLifecycleService.createMany({
      runtime: this.getMutationRuntime(),
      routeRouter: this.routeRouter,
      queryBuilderService: this.queryBuilderService,
      mutationPreparationService: this.mutationPreparationService,
      mutationAuthorizationService: this.mutationAuthorizationService,
      tableValidationService: this.tableValidationService,
      schemaActivationService: this.schemaActivationService,
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      tableName: this.tableName,
      tableMetadata: this.tableMetadata,
      context: this.context,
      data: opt.data,
      ...(opt.fields !== undefined ? { fields: opt.fields } : {}),
    });
  }

  async update(opt: DynamicUpdateOptions) {
    await this.ensureInit();
    const execute = () => this.executeUpdate(opt, this.getMutationRuntime());
    if (
      this.tableName === 'enfyra_route' &&
      opt.data &&
      hasRouteMethodSelections(opt.data) &&
      this.queryBuilderService.isSql() &&
      !isInDynamicTransactionScope(this.context)
    ) {
      return runWithDeferredDynamicTransactionEffects(this.context, execute, (attempt) =>
        this.queryBuilderService.transaction(attempt),
      );
    }
    return execute();
  }

  private executeUpdate(opt: DynamicUpdateOptions, runtime: DynamicMutationRuntime) {
    return this.mutationLifecycleService.update({
      runtime,
      routeRouter: this.routeRouter,
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      queryBuilderService: this.queryBuilderService,
      mutationPreparationService: this.mutationPreparationService,
      mutationAuthorizationService: this.mutationAuthorizationService,
      tableValidationService: this.tableValidationService,
      tableName: this.tableName,
      tableMetadata: this.tableMetadata,
      context: this.context,
      id: opt.id,
      data: opt.data,
      ...(opt.fields !== undefined ? { fields: opt.fields } : {}),
      ...(opt.returning !== undefined ? { returning: opt.returning } : {}),
      schemaActivationService: this.schemaActivationService,
    });
  }

  async updateLocked(opt: DynamicLockedUpdateOptions): Promise<unknown> {
    await this.ensureInit();
    if (!opt || !['string', 'number'].includes(typeof opt.id) || opt.id === '') {
      throw new BadRequestException('updateLocked requires a record id');
    }
    if (typeof opt.data !== 'function') throw new BadRequestException('updateLocked data must be a callback');
    const strategy = this.routeRouter.getStrategy(this.tableName);
    if (strategy.kind !== 'generic' || strategy.normalizeUpdate || strategy.afterUpdateWrite || strategy.afterUpdateReload || strategy.afterUpdateCommit) {
      throw new BadRequestException('updateLocked supports plain generic tables only');
    }
    return runWithDeferredDynamicTransactionEffects(this.context, async () => {
      const result = await this.readService.find(
        {
          filter: { [this.getIdField()]: { _eq: opt.id } },
          fields: '*',
          deep: {},
          limit: 1,
          page: 1,
          sort: this.getIdField(),
          meta: [],
        },
        false,
      );
      const current = result?.data?.[0];
      if (!current) throw new BadRequestException('updateLocked record not found');
      const preloadedExisting = !this.enforceFieldPermission
        ? structuredClone(current)
        : undefined;
      const data = await opt.data(current);
      if (!data || typeof data !== 'object' || Array.isArray(data)) {
        throw new BadRequestException('updateLocked data callback must return a record patch');
      }
      return this.executeUpdate({
        id: opt.id,
        data,
        ...(opt.fields !== undefined ? { fields: opt.fields } : {}),
      }, {
        ...this.getMutationRuntime(),
        readLocked: false,
        ...(preloadedExisting !== undefined ? { preloadedExisting } : {}),
        find: (options) =>
          this.readService.find(
            { ...options, page: 1, limit: 1, meta: [] },
            false,
          ),
      });
    }, (attempt) => this.queryBuilderService.runWithLockedRecord(this.tableName, opt.id, attempt));
  }

  async findLocked(opt: DynamicLockedReadOptions) {
    await this.ensureInit();
    if (!isInDynamicTransactionScope(this.context)) {
      throw new BadRequestException('findLocked requires $transaction.run');
    }
    if (!['postgres', 'mysql'].includes(this.queryBuilderService.getDatabaseType())) {
      throw new BadRequestException('findLocked requires a PostgreSQL/MySQL database');
    }
    if (!opt || !['string', 'number'].includes(typeof opt.id) || opt.id === '') {
      throw new BadRequestException('findLocked requires a record id');
    }
    return this.queryBuilderService.runWithLockedRecord(this.tableName, opt.id, () =>
      this.readService.find({
        filter: { [this.getIdField()]: { _eq: opt.id } },
        fields: opt.fields ?? '*',
        deep: opt.deep ?? {},
        page: 1,
        limit: 1,
        sort: this.getIdField(),
        meta: [],
      }, true),
    );
  }

  async updateMany(opt: {
    ids: Array<string | number>;
    data: Record<string, unknown>;
    fields?: string | string[];
  }): Promise<DynamicMutationManyResult> {
    await this.ensureInit();
    return this.mutationLifecycleService.updateMany({
      runtime: this.getMutationRuntime(),
      routeRouter: this.routeRouter,
      queryBuilderService: this.queryBuilderService,
      mutationPreparationService: this.mutationPreparationService,
      mutationAuthorizationService: this.mutationAuthorizationService,
      tableValidationService: this.tableValidationService,
      schemaActivationService: this.schemaActivationService,
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      tableName: this.tableName,
      tableMetadata: this.tableMetadata,
      context: this.context,
      ids: opt.ids,
      data: opt.data,
      ...(opt.fields !== undefined ? { fields: opt.fields } : {}),
    });
  }

  async delete(opt: { id: string | number }) {
    await this.ensureInit();
    return this.mutationLifecycleService.delete({
      runtime: this.getMutationRuntime(),
      routeRouter: this.routeRouter,
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      queryBuilderService: this.queryBuilderService,
      mutationAuthorizationService: this.mutationAuthorizationService,
      tableValidationService: this.tableValidationService,
      tableName: this.tableName,
      tableMetadata: this.tableMetadata,
      context: this.context,
      id: opt.id,
      schemaActivationService: this.schemaActivationService,
    });
  }

  async deleteMany(opt: {
    ids: Array<string | number>;
  }): Promise<DynamicMutationManyDeleteResult> {
    await this.ensureInit();
    return this.mutationLifecycleService.deleteMany({
      runtime: this.getMutationRuntime(),
      routeRouter: this.routeRouter,
      queryBuilderService: this.queryBuilderService,
      mutationAuthorizationService: this.mutationAuthorizationService,
      tableValidationService: this.tableValidationService,
      schemaActivationService: this.schemaActivationService,
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      tableName: this.tableName,
      tableMetadata: this.tableMetadata,
      context: this.context,
      ids: opt.ids,
    });
  }

  private async reload(opts?: {
    ids?: (string | number)[];
    affectedTables?: string[];
    tableRenames?: TCacheInvalidationPayload['tableRenames'];
    critical?: boolean;
  }) {
    const payload: TCacheInvalidationPayload = {
      table: this.tableName,
      action: 'reload',
      timestamp: Date.now(),
      scope: opts?.ids?.length ? 'partial' : 'full',
      ...(opts?.ids !== undefined ? { ids: opts.ids } : {}),
      ...(opts?.affectedTables !== undefined ? { affectedTables: opts.affectedTables } : {}),
      ...(opts?.critical !== undefined ? { critical: opts.critical } : {}),
      ...(opts?.tableRenames !== undefined ? { tableRenames: opts.tableRenames } : {}),
    };
    const emit = async () => {
      if (typeof this.eventEmitter.emitAsync === 'function') {
        await this.eventEmitter.emitAsync(CACHE_EVENTS.INVALIDATE, payload);
        return;
      }
      this.eventEmitter.emit(CACHE_EVENTS.INVALIDATE, payload);
    };
    if (deferDynamicTransactionEffect(this.context, emit)) return;
    await emit();
  }

  private emitTableMutation(
    action: 'create' | 'update' | 'delete',
    ids?: (string | number)[],
    data?: any,
  ) {
    const payload = {
      table: this.tableName,
      action,
      ids,
      data,
      userId: this.context?.$user?.id ?? this.context?.$user?._id ?? null,
    };
    const emit = () => {
      this.eventEmitter.emit(DATA_EVENTS.TABLE_MUTATION, payload);
    };
    if (deferDynamicTransactionEffect(this.context, emit)) return;
    emit();
  }
}
