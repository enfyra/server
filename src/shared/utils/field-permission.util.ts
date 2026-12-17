import {
  type TCompiledFieldPolicy,
  type TFieldPermissionAction,
  type TFieldPermissionRule,
} from '../../engines/cache';
import type {
  TResolvedFieldSubjectPolicy,
  TResolvedTableFieldPolicy,
} from '../types/field-permission-resolved.types';
import {
  getFieldPermissionConditionFields,
  matchFieldPermissionCondition,
} from './field-permission-condition.util';
import { getUserRoleIds } from './user-role.util';

export type TFieldPermissionDecision = {
  allowed: boolean;
  reason?: string;
};

function toIdString(v: any): string | null {
  if (v === undefined || v === null) return null;
  return String(v?._id ?? v?.id ?? v);
}

function getUserId(user: any): string | null {
  if (!user || user.isAnonymous) return null;
  return toIdString(user);
}

type TFieldPermissionSubject = 'column' | 'relation';

export type TFieldPermissionContext = {
  user: any;
  tableName: string;
  action: TFieldPermissionAction;
  subjectType: TFieldPermissionSubject;
  subjectName: string;
  record?: any | null;
};

export type TFieldPermissionPolicyReader = {
  getFieldPermissionPoliciesFor(
    user: any,
    tableName: string,
    action: TFieldPermissionAction,
  ): TCompiledFieldPolicy[] | Promise<TCompiledFieldPolicy[]>;
};

function isRuleForSubject(
  rule: TFieldPermissionRule,
  ctx: TFieldPermissionContext,
): boolean {
  if (rule.tableName !== ctx.tableName) return false;
  if (rule.action !== ctx.action) return false;
  if (rule.isEnabled !== true) return false;

  if (ctx.subjectType === 'column') {
    return rule.columnName === ctx.subjectName;
  }
  return rule.relationPropertyName === ctx.subjectName;
}

export function fieldPermissionRuleMatchesSubject(
  rule: TFieldPermissionRule,
  ctx: Pick<TFieldPermissionContext, 'tableName' | 'action' | 'subjectType' | 'subjectName'>,
): boolean {
  return isRuleForSubject(rule, { ...ctx, user: null });
}

export function fieldPermissionRuleAppliesToUser(rule: TFieldPermissionRule, user: any): boolean {
  return ruleAppliesToUser(rule, user);
}

function ruleAppliesToUser(rule: TFieldPermissionRule, user: any): boolean {
  const userId = getUserId(user);
  const roleIds = getUserRoleIds(user);

  const isUserSpecific =
    userId != null && rule.allowedUserIds?.includes(userId);
  const isRoleMatch = rule.roleId != null && roleIds.has(rule.roleId);

  if (rule.roleId != null && rule.allowedUserIds.length > 0) {
    return Boolean(isUserSpecific || isRoleMatch);
  }

  if (rule.allowedUserIds && rule.allowedUserIds.length > 0) {
    return isUserSpecific;
  }
  if (rule.roleId == null) {
    return true;
  }
  return isRoleMatch;
}

export const EMPTY_RESOLVED_TABLE_POLICY: TResolvedTableFieldPolicy = {
  empty: true,
  user: null,
  userId: null,
  columns: new Map(),
  relations: new Map(),
};

function createEmptySubjectPolicy(): TResolvedFieldSubjectPolicy {
  return {
    invalidScope: false,
    unconditionalDecision: null,
    unconditionalTier: null,
    conditionalRules: [],
    conditionalFields: null,
  };
}

function recordResolvedRule(
  map: Map<string, TResolvedFieldSubjectPolicy>,
  subjectName: string,
  rule: TFieldPermissionRule,
  isUserSpecific: boolean,
): void {
  let entry = map.get(subjectName);
  if (!entry) {
    entry = createEmptySubjectPolicy();
    map.set(subjectName, entry);
  }
  if (rule.roleId != null && (rule.allowedUserIds?.length ?? 0) > 0) {
    entry.invalidScope = true;
  }
  if (rule.condition != null) {
    entry.conditionalRules.push(rule);
    return;
  }
  const tier: 3 | 4 = isUserSpecific ? 3 : 4;
  if (entry.unconditionalTier === null || tier < entry.unconditionalTier) {
    entry.unconditionalTier = tier;
    entry.unconditionalDecision = rule.effect === 'allow';
  } else if (tier === entry.unconditionalTier && rule.effect === 'deny') {
    entry.unconditionalDecision = false;
  }
}

export function compileTableFieldPolicy(
  policies: readonly TCompiledFieldPolicy[] | undefined,
  user: any,
  tableName: string,
  action: TFieldPermissionAction,
): TResolvedTableFieldPolicy {
  if (!policies || policies.length === 0) {
    return EMPTY_RESOLVED_TABLE_POLICY;
  }

  const userId = getUserId(user);
  const roleIds = getUserRoleIds(user);
  const columns = new Map<string, TResolvedFieldSubjectPolicy>();
  const relations = new Map<string, TResolvedFieldSubjectPolicy>();

  for (const policy of policies) {
    for (const rule of policy.rules ?? []) {
      if (
        rule.isEnabled !== true ||
        rule.tableName !== tableName ||
        rule.action !== action
      ) {
        continue;
      }

      const allowedUserCount = rule.allowedUserIds?.length ?? 0;
      const isUserSpecific =
        userId != null &&
        allowedUserCount > 0 &&
        rule.allowedUserIds.includes(userId);
      const isRoleMatch = rule.roleId != null && roleIds.has(rule.roleId);

      let applies: boolean;
      if (rule.roleId != null && allowedUserCount > 0) {
        applies = isUserSpecific || isRoleMatch;
      } else if (allowedUserCount > 0) {
        applies = isUserSpecific;
      } else if (rule.roleId == null) {
        applies = true;
      } else {
        applies = isRoleMatch;
      }
      if (!applies) continue;

      if (rule.columnName) {
        recordResolvedRule(columns, rule.columnName, rule, isUserSpecific);
      }
      if (rule.relationPropertyName) {
        recordResolvedRule(
          relations,
          rule.relationPropertyName,
          rule,
          isUserSpecific,
        );
      }
    }
  }

  if (columns.size === 0 && relations.size === 0) {
    return EMPTY_RESOLVED_TABLE_POLICY;
  }

  return {
    empty: false,
    user,
    userId,
    columns,
    relations,
  };
}

export function resolveTableFieldPolicy(
  policyReader: TFieldPermissionPolicyReader,
  user: any,
  tableName: string,
  action: TFieldPermissionAction,
): TResolvedTableFieldPolicy | Promise<TResolvedTableFieldPolicy> {
  const raw = policyReader.getFieldPermissionPoliciesFor?.(
    user,
    tableName,
    action,
  );
  if (!raw || Array.isArray(raw)) {
    return compileTableFieldPolicy(raw, user, tableName, action);
  }
  return Promise.resolve(raw).then((policies) =>
    compileTableFieldPolicy(policies, user, tableName, action),
  );
}

export function decideResolvedFieldPermission(
  resolved: TResolvedTableFieldPolicy,
  subjectType: TFieldPermissionSubject,
  subjectName: string,
  record: any | null | undefined,
  defaultAllowed: boolean,
): TFieldPermissionDecision {
  if (resolved.empty) {
    return { allowed: defaultAllowed };
  }

  const entry = (
    subjectType === 'column' ? resolved.columns : resolved.relations
  ).get(subjectName);
  if (!entry) {
    return { allowed: defaultAllowed };
  }
  if (entry.invalidScope) {
    return {
      allowed: false,
      reason:
        'Invalid field permission scope: role and allowedUsers cannot be combined',
    };
  }

  if (entry.conditionalRules.length > 0) {
    let t1Deny = false;
    let t1Allow = false;
    let t2Deny = false;
    let t2Allow = false;
    const normalizedRecord = record ?? null;

    for (const rule of entry.conditionalRules) {
      if (
        !matchFieldPermissionCondition(
          rule.condition,
          normalizedRecord,
          resolved.user,
        )
      ) {
        continue;
      }
      const isUserSpecific =
        resolved.userId != null &&
        (rule.allowedUserIds?.includes(resolved.userId) ?? false);
      if (isUserSpecific) {
        if (rule.effect === 'deny') t1Deny = true;
        else if (rule.effect === 'allow') t1Allow = true;
      } else {
        if (rule.effect === 'deny') t2Deny = true;
        else if (rule.effect === 'allow') t2Allow = true;
      }
    }

    if (t1Deny) return { allowed: false, reason: 'Denied by rule (tier 1)' };
    if (t1Allow) return { allowed: true };
    if (t2Deny) return { allowed: false, reason: 'Denied by rule (tier 2)' };
    if (t2Allow) return { allowed: true };
  }

  if (entry.unconditionalTier !== null) {
    return entry.unconditionalDecision
      ? { allowed: true }
      : {
          allowed: false,
          reason: `Denied by rule (tier ${entry.unconditionalTier})`,
        };
  }

  return { allowed: defaultAllowed };
}

export function getResolvedConditionalFields(
  resolved: TResolvedTableFieldPolicy,
  subjectType: TFieldPermissionSubject,
  subjectName: string,
): string[] | null {
  if (resolved.empty) {
    return null;
  }
  const entry = (
    subjectType === 'column' ? resolved.columns : resolved.relations
  ).get(subjectName);
  if (!entry || entry.conditionalRules.length === 0) {
    return null;
  }
  if (entry.conditionalFields === null) {
    entry.conditionalFields = entry.conditionalRules.flatMap((rule) =>
      getFieldPermissionConditionFields(rule.condition),
    );
  }
  return entry.conditionalFields;
}

export function hasConditionalRulesForAnyField(
  resolved: TResolvedTableFieldPolicy,
  fields: readonly string[],
): boolean {
  if (resolved.empty) {
    return false;
  }
  return fields.some(
    (field) =>
      (resolved.columns.get(field)?.conditionalRules.length ?? 0) > 0 ||
      (resolved.relations.get(field)?.conditionalRules.length ?? 0) > 0,
  );
}

export async function decideFieldPermission(
  policyReader: TFieldPermissionPolicyReader,
  ctx: TFieldPermissionContext,
  opt?: { defaultAllowed?: boolean },
): Promise<TFieldPermissionDecision> {
  const defaultAllowed = opt?.defaultAllowed ?? true;
  const resolved = await resolveTableFieldPolicy(
    policyReader,
    ctx.user,
    ctx.tableName,
    ctx.action,
  );
  return decideResolvedFieldPermission(
    resolved,
    ctx.subjectType,
    ctx.subjectName,
    ctx.record,
    defaultAllowed,
  );
}

export function formatFieldPermissionErrorMessage(opts: {
  action: 'read' | 'create' | 'update' | 'filter' | 'sort';
  tableName: string;
  fields: Array<{ type: 'column' | 'relation'; name: string }>;
}): string {
  const parts = opts.fields.map((f) =>
    f.type === 'column' ? `column '${f.name}'` : `relation '${f.name}'`,
  );
  const joined = parts.join(', ');
  return `You do not have permission to ${opts.action} ${joined} on table '${opts.tableName}'.`;
}
