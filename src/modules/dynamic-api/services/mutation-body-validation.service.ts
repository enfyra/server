import type { z } from 'zod';
import { BadRequestException } from '../../../domain/exceptions';
import { CACHE_IDENTIFIERS } from '../../../shared/utils/cache-events.constants';
import { buildZodFromMetadata } from '../../../shared/utils/zod-from-metadata';
import { parseOrBadRequest } from '../../../shared/utils/zod-parse.util';
import { stripUnauthorizedMutationFields } from '../../../shared/utils/strip-unauthorized-mutation-fields.util';
import { fieldPermissionRuleAppliesToUser } from '../../../shared/utils/field-permission.util';
import type { QueryBuilderService } from '@enfyra/kernel';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import type {
  TMutationBodyMode,
  TMutationBodyValidationOptions,
  TMutationBodyValidationResult,
} from '../types/mutation-body-validation.types';

export class MutationBodyValidationService {
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly queryBuilderService: QueryBuilderService;
  private readonly schemaCache = new WeakMap<
    object,
    WeakMap<object, Map<string, z.ZodObject<any> | null>>
  >();

  constructor(deps: {
    runtimeRegistryService: RuntimeRegistryService;
    queryBuilderService: QueryBuilderService;
  }) {
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.queryBuilderService = deps.queryBuilderService;
  }

  private resolveSchema(
    metadata: any,
    rulesByColumn: Map<string, any[]>,
    tableName: string,
    tableMeta: any,
    mode: TMutationBodyMode,
  ): z.ZodObject<any> | null {
    const canCache =
      metadata !== null &&
      typeof metadata === 'object' &&
      rulesByColumn !== null &&
      typeof rulesByColumn === 'object';
    if (canCache) {
      let byRules = this.schemaCache.get(metadata);
      if (!byRules) {
        byRules = new WeakMap();
        this.schemaCache.set(metadata, byRules);
      }
      let byTableMode = byRules.get(rulesByColumn);
      if (!byTableMode) {
        byTableMode = new Map();
        byRules.set(rulesByColumn, byTableMode);
      }
      const cacheKey = `${tableName}:${mode}`;
      if (byTableMode.has(cacheKey)) {
        return byTableMode.get(cacheKey) ?? null;
      }
      const built =
        buildZodFromMetadata({
          tableMeta,
          mode,
          rulesForColumn: (columnId) =>
            rulesByColumn.get(String(columnId)) ?? [],
          getTableMetadata: (name) => metadata?.tables?.get(name) ?? null,
        }) ?? null;
      byTableMode.set(cacheKey, built);
      return built;
    }

    return (
      buildZodFromMetadata({
        tableMeta,
        mode,
        rulesForColumn: (columnId) => rulesByColumn.get(String(columnId)) ?? [],
        getTableMetadata: (name) => metadata?.tables?.get(name) ?? null,
      }) ?? null
    );
  }

  private async hasConditionalUpdatePermissionRule(
    user: unknown,
    tableName: string,
    bodyRecord: Record<string, unknown>,
  ): Promise<boolean> {
    if (Object.keys(bodyRecord).length === 0) return false;
    const policies =
      (await this.runtimeRegistryService.getFieldPermissionPoliciesFor?.(
        user,
        tableName,
        'update',
      )) ?? [];
    for (const policy of policies) {
      for (const rule of policy.rules ?? []) {
        if (
          rule.isEnabled !== true ||
          rule.condition == null ||
          rule.tableName !== tableName ||
          rule.action !== 'update'
        ) {
          continue;
        }
        const touchesColumn =
          rule.columnName != null &&
          Object.prototype.hasOwnProperty.call(bodyRecord, rule.columnName);
        const touchesRelation =
          rule.relationPropertyName != null &&
          Object.prototype.hasOwnProperty.call(
            bodyRecord,
            rule.relationPropertyName,
          );
        if (!touchesColumn && !touchesRelation) continue;
        if (fieldPermissionRuleAppliesToUser(rule, user)) {
          return true;
        }
      }
    }
    return false;
  }

  async validate(
    options: TMutationBodyValidationOptions,
  ): Promise<TMutationBodyValidationResult> {
    const { tableName, mode, body, user, recordId } = options;
    if (body === null || body === undefined) {
      throw new BadRequestException(['body is required']);
    }
    if (Array.isArray(body)) {
      throw new BadRequestException(['body must be an object, not an array']);
    }
    if (typeof body !== 'object') {
      throw new BadRequestException(['body must be an object']);
    }

    const metadata: any = this.runtimeRegistryService.requireMetadata();
    const tableMeta = metadata?.tables?.get(tableName) ?? null;
    if (!tableMeta || tableMeta.validateBody === false) {
      return { body: body as Record<string, unknown>, changed: false };
    }
    const rulesByColumn: Map<string, any[]> =
      this.runtimeRegistryService.requireActiveData(
        CACHE_IDENTIFIERS.COLUMN_RULE,
      );
    const schema = this.resolveSchema(
      metadata,
      rulesByColumn,
      tableName,
      tableMeta,
      mode,
    );
    if (!schema) {
      return { body: body as Record<string, unknown>, changed: false };
    }

    const bodyRecord = body as Record<string, unknown>;
    let permissionRecord: Record<string, unknown> = bodyRecord;
    if (
      mode === 'update' &&
      recordId != null &&
      !(user as { isRootAdmin?: boolean } | null | undefined)?.isRootAdmin &&
      (await this.hasConditionalUpdatePermissionRule(
        user,
        tableName,
        bodyRecord,
      ))
    ) {
      const idField =
        tableMeta.columns?.find((column: any) => column?.isPrimary)?.name ??
        'id';
      const existing = await this.queryBuilderService.find({
        table: tableName,
        fields: '*',
        filter: { [idField]: { _eq: recordId } },
        limit: 1,
      });
      permissionRecord = existing?.data?.[0] ?? permissionRecord;
    }

    const permissionBody = await stripUnauthorizedMutationFields({
      action: mode,
      body: bodyRecord,
      policyReader: this.runtimeRegistryService,
      record: permissionRecord,
      tableMeta,
      tableName,
      user,
    });
    const validationBody =
      mode === 'update'
        ? stripNonUpdatableColumns(permissionBody, tableMeta)
        : permissionBody;

    parseOrBadRequest(schema, validationBody);
    return {
      body: validationBody,
      changed: validationBody !== body,
    };
  }
}

function stripNonUpdatableColumns(
  body: Record<string, unknown>,
  tableMeta: any,
): Record<string, unknown> {
  const nonUpdatableColumns = (tableMeta?.columns || [])
    .filter((column: any) => column?.isUpdatable === false)
    .map((column: any) => column.name)
    .filter(Boolean);

  if (nonUpdatableColumns.length === 0) return body;

  let stripped = body;
  for (const key of nonUpdatableColumns) {
    if (Object.prototype.hasOwnProperty.call(stripped, key)) {
      if (stripped === body) stripped = { ...body };
      delete stripped[key];
    }
  }
  return stripped;
}
