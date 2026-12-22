import { BadRequestException } from '../../../domain/exceptions';
import type { DynamicMutationPreparationService } from './dynamic-mutation-preparation.service';
import type { DynamicMutationAuthorizationService } from './dynamic-mutation-authorization.service';
import type { DynamicApiTableValidationService } from './table-validation.service';
import type { TableRouteRouter } from '../repositories/table-route.router';
import type { RuntimeMetadataSchemaRouterService } from '../../table-management/services/runtime-metadata-schema-router.service';
import type { QueryBuilderService } from '@enfyra/kernel';
import type { DynamicBatchCreateResult } from '../types/dynamic-mutation-lifecycle.types';
import { coerceTemporalContractValue, isTemporalColumnType } from '../../../shared/utils/temporal-write.util';

export class DynamicBatchCreationService {
  constructor(
    private readonly mutationPreparationService: DynamicMutationPreparationService,
    private readonly mutationAuthorizationService: DynamicMutationAuthorizationService,
    private readonly tableValidationService: DynamicApiTableValidationService,
    private readonly routeRouter: TableRouteRouter,
    private readonly runtimeMetadataSchemaRouterService: RuntimeMetadataSchemaRouterService,
    private readonly queryBuilderService: QueryBuilderService,
  ) {}

  async createBatch(
    tableName: string,
    tableMetadata: any,
    data: any,
  ): Promise<DynamicBatchCreateResult> {
    if (this.runtimeMetadataSchemaRouterService.handles(tableName)) {
      throw new BadRequestException(
        `Batch create is not supported for ${tableName}. Use single-record operations.`,
      );
    }
    if (tableName === 'enfyra_table') {
      throw new BadRequestException('Batch create is not supported for tables');
    }

    const rows = Array.isArray(data) ? data : [data];
    if (rows.length === 0) {
      throw new BadRequestException('data must contain at least one record');
    }
    if (tableMetadata?.isSingleRecord && rows.length > 1) {
      throw new BadRequestException(
        `Table '${tableName}' is configured as single-record and cannot accept multiple rows`,
      );
    }

    const relationNames = new Set<string>(
      (tableMetadata?.relations ?? [])
        .map((rel: any) => rel?.propertyName)
        .filter((name: unknown): name is string => typeof name === 'string'),
    );
    for (const row of rows) {
      if (!row || typeof row !== 'object') continue;
      for (const relName of relationNames) {
        const val = row[relName];
        if (
          val !== undefined &&
          val !== null &&
          typeof val === 'object' &&
          !(val instanceof Date)
        ) {
          throw new BadRequestException(
            `Nested relation writes ("${relName}") are not supported with batch: true. Use create or createMany instead.`,
          );
        }
      }
    }

    const preparedRows: Record<string, any>[] = [];
    const strategy = this.routeRouter.getStrategy(tableName);
    await this.tableValidationService.assertTableValid({
      operation: 'create',
      tableName,
      tableMetadata,
    });
    const resolvedFieldPolicy =
      await this.mutationAuthorizationService.resolveDirectFieldPolicy('create');
    for (const row of rows) {
      preparedRows.push(
        await this.mutationPreparationService.prepareCreateBody(
          row,
          tableName,
          tableMetadata,
          this.mutationAuthorizationService,
          this.tableValidationService,
          strategy,
          {
            skipTableValidation: true,
            ...(resolvedFieldPolicy != null ? { resolvedFieldPolicy } : {}),
          },
        ),
      );
    }

    const temporalColumns = (tableMetadata?.columns ?? []).filter(
      (column: any) => isTemporalColumnType(column.type),
    );
    for (const body of preparedRows) {
      for (const column of temporalColumns) {
        if (Object.prototype.hasOwnProperty.call(body, column.name)) {
          coerceTemporalContractValue(body[column.name], column.type);
        }
      }
    }

    for (const body of preparedRows) {
      await (this.queryBuilderService as any).insert(tableName, body, {
        batch: true,
      });
    }

    return {
      accepted: true,
      batch: true,
      count: preparedRows.length,
    };
  }
}
