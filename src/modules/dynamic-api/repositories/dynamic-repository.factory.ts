import { EventEmitter2 } from 'eventemitter2';
import { DynamicRepository } from './dynamic.repository';
import { RuntimeMetadataSchemaRouterService } from '../../table-management';
import { QueryBuilderService } from '@enfyra/kernel';
import { PolicyService } from '../../../domain/policy';
import { DynamicApiTableValidationService } from '../services/table-validation.service';
import { GuardValidationService } from '../services/guard-validation.service';
import { DynamicReadAuthorizationService } from '../services/dynamic-read-authorization.service';
import { DynamicMutationPreparationService } from '../services/dynamic-mutation-preparation.service';
import { DynamicMutationLifecycleService } from '../services/dynamic-mutation-lifecycle.service';
import { DynamicTableRouteHandlerService } from '../services/dynamic-table-route-handler.service';
import { TableRouteRouter } from './table-route.router';
import {
  type BcryptService,
  type PatVerifierService,
  UserRevocationService,
} from '../../../domain/auth';
import { TDynamicContext } from '../../../shared/types';
import { FlowQueueMaintenanceService } from '../../flow';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import type { RuntimeSchemaActivationGateService } from '../../table-management';

export class DynamicRepositoryFactory {
  private readonly runtimeMetadataSchemaRouterService: RuntimeMetadataSchemaRouterService;
  private readonly queryBuilderService: QueryBuilderService;
  private readonly policyService: PolicyService;
  private readonly tableValidationService: DynamicApiTableValidationService;
  private readonly guardValidationService: GuardValidationService;
  private readonly userRevocationService: UserRevocationService;
  private readonly patVerifierService: PatVerifierService | undefined;
  private readonly bcryptService: BcryptService;
  private readonly flowQueueMaintenanceService: FlowQueueMaintenanceService;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly eventEmitter: EventEmitter2;
  private readonly runtimeSchemaActivationGateService: RuntimeSchemaActivationGateService;
  private readonly readAuthorizationService: DynamicReadAuthorizationService;
  private readonly mutationPreparationService: DynamicMutationPreparationService;
  private readonly mutationLifecycleService: DynamicMutationLifecycleService;
  private readonly routeRouter: TableRouteRouter;

  constructor(deps: {
    runtimeMetadataSchemaRouterService: RuntimeMetadataSchemaRouterService;
    queryBuilderService: QueryBuilderService;
    policyService: PolicyService;
    tableValidationService: DynamicApiTableValidationService;
    guardValidationService: GuardValidationService;
    userRevocationService: UserRevocationService;
    patVerifierService?: PatVerifierService;
    bcryptService: BcryptService;
    flowQueueMaintenanceService: FlowQueueMaintenanceService;
    runtimeRegistryService: RuntimeRegistryService;
    eventEmitter: EventEmitter2;
    runtimeSchemaActivationGateService: RuntimeSchemaActivationGateService;
  }) {
    this.runtimeMetadataSchemaRouterService =
      deps.runtimeMetadataSchemaRouterService;
    this.queryBuilderService = deps.queryBuilderService;
    this.policyService = deps.policyService;
    this.tableValidationService = deps.tableValidationService;
    this.guardValidationService = deps.guardValidationService;
    this.userRevocationService = deps.userRevocationService;
    this.patVerifierService = deps.patVerifierService;
    this.bcryptService = deps.bcryptService;
    this.flowQueueMaintenanceService = deps.flowQueueMaintenanceService;
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.eventEmitter = deps.eventEmitter;
    this.runtimeSchemaActivationGateService =
      deps.runtimeSchemaActivationGateService;
    this.readAuthorizationService = new DynamicReadAuthorizationService({
      runtimeRegistryService: this.runtimeRegistryService,
    });
    this.mutationPreparationService = new DynamicMutationPreparationService();
    this.mutationLifecycleService = new DynamicMutationLifecycleService();
    this.routeRouter = new TableRouteRouter(
      new DynamicTableRouteHandlerService({
        bcryptService: this.bcryptService,
        flowQueueMaintenanceService: this.flowQueueMaintenanceService,
        guardValidationService: this.guardValidationService,
        ...(this.patVerifierService !== undefined
          ? { patVerifierService: this.patVerifierService }
          : {}),
        queryBuilderService: this.queryBuilderService,
        runtimeMetadataSchemaRouterService:
          this.runtimeMetadataSchemaRouterService,
        userRevocationService: this.userRevocationService,
      }),
    );
  }

  create(
    tableName: string,
    context: TDynamicContext,
    enforceFieldPermission?: boolean,
  ): DynamicRepository {
    return new DynamicRepository({
      tableName,
      context,
      ...(enforceFieldPermission !== undefined ? { enforceFieldPermission } : {}),
      runtimeMetadataSchemaRouterService:
        this.runtimeMetadataSchemaRouterService,
      queryBuilderService: this.queryBuilderService,
      policyService: this.policyService,
      tableValidationService: this.tableValidationService,
      guardValidationService: this.guardValidationService,
      userRevocationService: this.userRevocationService,
      bcryptService: this.bcryptService,
      flowQueueMaintenanceService: this.flowQueueMaintenanceService,
      runtimeRegistryService: this.runtimeRegistryService,
      eventEmitter: this.eventEmitter,
      runtimeSchemaActivationGateService:
        this.runtimeSchemaActivationGateService,
      readAuthorizationService: this.readAuthorizationService,
      mutationPreparationService: this.mutationPreparationService,
      mutationLifecycleService: this.mutationLifecycleService,
      routeRouter: this.routeRouter,
    });
  }
}
