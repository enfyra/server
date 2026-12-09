import { asClass } from 'awilix';
import {
  PolicyService,
  SchemaMigrationValidatorService,
  SystemSafetyAuditorService,
} from '../../domain/policy';
import { RuntimeSchemaContractCompilerService } from '../../modules/table-management/services/runtime-schema-contract-compiler.service';
import { RuntimeSchemaPhysicalPlannerService } from '../../modules/table-management/services/runtime-schema-physical-planner.service';
import { RuntimeMetadataSchemaRouterService } from '../../modules/table-management/services/runtime-metadata-schema-router.service';
import { RuntimeSchemaExecutorService } from '../../modules/table-management/services/runtime-schema-executor.service';
import { RuntimeSchemaTargetAttestorService } from '../../modules/table-management/services/runtime-schema-target-attestor.service';
import { RuntimeSchemaUnitOfWorkService } from '../../modules/table-management/services/runtime-schema-unit-of-work.service';
import { RuntimeSchemaJournalService } from '../../modules/table-management/services/runtime-schema-journal.service';
import { RuntimeSchemaActivationGateService } from '../../modules/table-management/services/runtime-schema-activation-gate.service';

export const policySchemaRegisters = {
  policyService: asClass(PolicyService).singleton(),
  schemaMigrationValidatorService: asClass(SchemaMigrationValidatorService).singleton(),
  runtimeSchemaContractCompilerService: asClass(RuntimeSchemaContractCompilerService).singleton(),
  runtimeSchemaPhysicalPlannerService: asClass(RuntimeSchemaPhysicalPlannerService).singleton(),
  runtimeMetadataSchemaRouterService: asClass(RuntimeMetadataSchemaRouterService).singleton(),
  runtimeSchemaExecutorService: asClass(RuntimeSchemaExecutorService).singleton(),
  runtimeSchemaTargetAttestorService: asClass(RuntimeSchemaTargetAttestorService).singleton(),
  runtimeSchemaUnitOfWorkService: asClass(RuntimeSchemaUnitOfWorkService).singleton(),
  runtimeSchemaJournalService: asClass(RuntimeSchemaJournalService).singleton(),
  runtimeSchemaActivationGateService: asClass(RuntimeSchemaActivationGateService).singleton(),
  systemSafetyAuditorService: asClass(SystemSafetyAuditorService).singleton(),
} as const;
