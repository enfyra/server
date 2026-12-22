import { BadRequestException } from '../../../domain/exceptions';
import { isPolicyDeny } from '../../../domain/policy';
import type { TResolvedTableFieldPolicy } from '../../../shared/types/field-permission-resolved.types';
import {
  getResolvedConditionalFields,
  resolveTableFieldPolicy,
} from '../../../shared/utils/field-permission.util';
import { stripUnauthorizedMutationFields } from '../../../shared/utils/strip-unauthorized-mutation-fields.util';
import type { DynamicMutationAuthorizationDependencies } from '../types/dynamic-mutation-authorization.types';

export class DynamicMutationAuthorizationService {
  constructor(
    private readonly dependencies: DynamicMutationAuthorizationDependencies,
  ) {}

  async assertMutationSafety(
    operation: 'create' | 'update' | 'delete',
    data: any,
    existing: any,
  ): Promise<void> {
    const decision = await this.dependencies.policyService.checkMutationSafety({
      operation,
      tableName: this.dependencies.tableName,
      data,
      existing,
      currentUser: this.dependencies.context.$user,
    });
    if (isPolicyDeny(decision)) {
      throw new BadRequestException(decision.message);
    }
  }

  async resolveDirectFieldPolicy(
    action: 'create' | 'update',
  ): Promise<TResolvedTableFieldPolicy | null> {
    const { context, enforceFieldPermission, runtimeRegistryService, tableName } =
      this.dependencies;
    if (!enforceFieldPermission || context?.$user?.isRootAdmin) return null;
    return await resolveTableFieldPolicy(
      runtimeRegistryService,
      context.$user,
      tableName,
      action,
    );
  }

  async stripUnauthorizedDirectFields(
    action: 'create' | 'update',
    body: Record<string, unknown>,
    existing?: any,
    resolvedPolicy?: TResolvedTableFieldPolicy,
  ): Promise<Record<string, unknown>> {
    const { context, enforceFieldPermission, runtimeRegistryService, tableName } =
      this.dependencies;
    if (!enforceFieldPermission || context?.$user?.isRootAdmin) return body;

    const meta = await runtimeRegistryService.lookupTableByName(tableName);
    if (!meta) return body;
    return stripUnauthorizedMutationFields({
      action,
      body,
      policyReader: runtimeRegistryService,
      record: existing,
      ...(resolvedPolicy !== undefined ? { resolvedPolicy } : {}),
      tableMeta: meta,
      tableName,
      user: context.$user,
    });
  }

  runWithMutationPolicy<T>(callback: () => Promise<T>): Promise<T> {
    return this.dependencies.queryBuilderService.runWithPolicy(
      (tableName, operation, data) =>
        this.assertCascadeMutationSafety(tableName, operation, data),
      callback,
    );
  }

  runWithFieldPermissionCheck<T>(callback: () => Promise<T>): Promise<T> {
    const { context, enforceFieldPermission, queryBuilderService } =
      this.dependencies;
    if (!enforceFieldPermission || context?.$user?.isRootAdmin) {
      return callback();
    }
    return queryBuilderService.runWithFieldPermissionCheck(
      (tableName, action, data) =>
        this.stripUnauthorizedCascadeFields(tableName, action, data),
      callback,
    );
  }

  private async assertCascadeMutationSafety(
    tableName: string,
    operation: 'create' | 'update' | 'delete',
    data: any,
  ): Promise<void> {
    let existing: any = null;
    if (
      (operation === 'update' || operation === 'delete') &&
      data &&
      typeof data === 'object'
    ) {
      const pkField = this.dependencies.queryBuilderService.getPkField();
      const recordId = data[pkField] ?? data.id ?? data._id;
      if (recordId !== undefined && recordId !== null && recordId !== '') {
        const found = await this.dependencies.queryBuilderService.find({
          table: tableName,
          filter: { [pkField]: { _eq: recordId } },
          fields: '*',
          limit: 1,
        });
        existing = found?.data?.[0] ?? null;
      }
    }
    const decision = await this.dependencies.policyService.checkMutationSafety({
      operation,
      tableName,
      data,
      existing,
      currentUser: this.dependencies.context.$user,
    });
    if (isPolicyDeny(decision)) {
      throw new BadRequestException(decision.message);
    }
  }

  private async stripUnauthorizedCascadeFields(
    tableName: string,
    action: 'create' | 'update',
    data: any,
  ): Promise<void> {
    const {
      context,
      enforceFieldPermission,
      queryBuilderService,
      runtimeRegistryService,
    } = this.dependencies;
    if (
      !enforceFieldPermission ||
      context?.$user?.isRootAdmin ||
      !data ||
      typeof data !== 'object'
    ) {
      return;
    }

    const meta = await runtimeRegistryService.lookupTableByName(tableName);
    if (!meta) return;

    const resolvedPolicy = await resolveTableFieldPolicy(
      runtimeRegistryService,
      context.$user,
      tableName,
      action,
    );

    let persistedRecord: any = null;
    if (action === 'update') {
      const hasConditionalField = Object.keys(data).some((key) => {
        const column = meta.columns?.find((item: any) => item.name === key);
        const relation = meta.relations?.find(
          (item: any) => item.propertyName === key,
        );
        if (!column && !relation) return false;
        return (
          getResolvedConditionalFields(
            resolvedPolicy,
            column ? 'column' : 'relation',
            key,
          ) !== null
        );
      });
      if (hasConditionalField) {
        const pkField = queryBuilderService.getPkField();
        const recordId = data[pkField] ?? data.id ?? data._id;
        if (recordId !== undefined && recordId !== null && recordId !== '') {
          const found = await queryBuilderService.find({
            table: tableName,
            filter: { [pkField]: { _eq: recordId } },
            fields: '*',
            limit: 1,
          });
          persistedRecord = found?.data?.[0] ?? null;
        }
      }
    }

    const stripped = await stripUnauthorizedMutationFields({
      action,
      body: data,
      policyReader: runtimeRegistryService,
      record: persistedRecord,
      resolvedPolicy,
      tableMeta: meta,
      tableName,
      user: context.$user,
    });
    if (stripped === data) return;
    for (const key of Object.keys(data)) delete data[key];
    Object.assign(data, stripped);
  }
}
