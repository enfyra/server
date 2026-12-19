import {
  decideResolvedFieldPermission,
  resolveTableFieldPolicy,
  type TFieldPermissionPolicyReader,
} from './field-permission.util';
import type { TResolvedTableFieldPolicy } from '../types/field-permission-resolved.types';
import type { TRequestedReadShape } from '../types/field-permission-read.types';

function parseRequestedFields(fields: any): {
  includeAll: boolean;
  set: Set<string>;
} {
  if (!fields || (Array.isArray(fields) && fields.length === 0)) {
    return { includeAll: true, set: new Set() };
  }
  const arr = Array.isArray(fields)
    ? fields
    : String(fields).split(',').map((s) => s.trim()).filter(Boolean);
  const set = new Set<string>();
  let includeAll = false;
  for (const f of arr) {
    if (f === '*') includeAll = true;
    const field = String(f);
    const dotIndex = field.indexOf('.');
    set.add(dotIndex === -1 ? field : field.slice(0, dotIndex));
  }
  return { includeAll, set };
}

type TableSanitizePlan = {
  alwaysDenied: Set<string>;
  dynamicColumns: Array<{ name: string; defaultAllowed: boolean }>;
  activeRelations: Array<{
    name: string;
    defaultAllowed: boolean;
    checkPolicy: boolean;
    targetTable: string | null;
  }>;
};

function isThenable<T>(value: unknown): value is PromiseLike<T> {
  return (
    value != null &&
    (typeof value === 'object' || typeof value === 'function') &&
    typeof (value as { then?: unknown }).then === 'function'
  );
}

function buildTableSanitizePlan(
  direct: any,
  resolved: TResolvedTableFieldPolicy,
  isRoot: boolean,
): TableSanitizePlan {
  const alwaysDenied = new Set<string>();
  const dynamicColumns: Array<{ name: string; defaultAllowed: boolean }> = [];
  const activeRelations: Array<{
    name: string;
    defaultAllowed: boolean;
    checkPolicy: boolean;
    targetTable: string | null;
  }> = [];

  for (const col of direct.columns || []) {
    const colName = col?.name;
    if (!colName || col.isPrimary === true) continue;
    const defaultAllowed = col.isPublished !== false;
    if (isRoot && defaultAllowed) continue;
    if (resolved.empty) {
      if (!defaultAllowed) {
        alwaysDenied.add(colName);
      }
      continue;
    }
    dynamicColumns.push({ name: colName, defaultAllowed });
  }

  for (const rel of direct.relations || []) {
    const relName = rel?.propertyName;
    if (!relName) continue;
    const defaultAllowed = rel.isPublished !== false;
    const checkPolicy = !resolved.empty && !(isRoot && defaultAllowed);
    if (!checkPolicy && !defaultAllowed) {
      alwaysDenied.add(relName);
      continue;
    }
    const targetTable = rel.targetTableName || rel.targetTable || null;
    if (checkPolicy || targetTable) {
      activeRelations.push({
        name: relName,
        defaultAllowed,
        checkPolicy,
        targetTable,
      });
    }
  }

  return { alwaysDenied, dynamicColumns, activeRelations };
}

export async function sanitizeFieldPermissionsResult(params: {
  value: any;
  tableName: string;
  user: any;
  action: 'read';
  fieldPermissionPolicyReader: TFieldPermissionPolicyReader;
  metadata: any;
  requested?: TRequestedReadShape;
  policyCache?: Map<string, TResolvedTableFieldPolicy>;
}): Promise<any> {
  const {
    value,
    tableName,
    user,
    action,
    fieldPermissionPolicyReader,
    metadata,
    requested,
  } = params;
  const isRoot = user?.isRootAdmin === true;
  const policyCache =
    params.policyCache ?? new Map<string, TResolvedTableFieldPolicy>();
  const planCache = new Map<string, TableSanitizePlan>();

  const getTablePlan = (
    currentTable: string,
    direct: any,
  ):
    | { resolved: TResolvedTableFieldPolicy; plan: TableSanitizePlan }
    | Promise<{ resolved: TResolvedTableFieldPolicy; plan: TableSanitizePlan }> => {
    const cachedPolicy = policyCache.get(currentTable);
    if (cachedPolicy) {
      let plan = planCache.get(currentTable);
      if (!plan) {
        plan = buildTableSanitizePlan(direct, cachedPolicy, isRoot);
        planCache.set(currentTable, plan);
      }
      return { resolved: cachedPolicy, plan };
    }
    const resolvedOrPromise = resolveTableFieldPolicy(
      fieldPermissionPolicyReader,
      user,
      currentTable,
      action,
    );
    if (!isThenable(resolvedOrPromise)) {
      policyCache.set(currentTable, resolvedOrPromise);
      const plan = buildTableSanitizePlan(direct, resolvedOrPromise, isRoot);
      planCache.set(currentTable, plan);
      return { resolved: resolvedOrPromise, plan };
    }
    return Promise.resolve(resolvedOrPromise).then((resolved) => {
      policyCache.set(currentTable, resolved);
      let plan = planCache.get(currentTable);
      if (!plan) {
        plan = buildTableSanitizePlan(direct, resolved, isRoot);
        planCache.set(currentTable, plan);
      }
      return { resolved, plan };
    });
  };

  const finishPendingRelations = async (
    out: Record<string, any>,
    pendingRelations: Array<{ name: string; value: any; targetTable: string }>,
    startIndex: number,
    firstPromise: PromiseLike<any>,
    currentRequested: TRequestedReadShape | undefined,
  ): Promise<any> => {
    out[pendingRelations[startIndex]!.name] = await firstPromise;
    for (let i = startIndex + 1; i < pendingRelations.length; i++) {
      const entry = pendingRelations[i]!;
      out[entry.name] = await walk(
        entry.value,
        entry.targetTable,
        currentRequested?.deep?.[entry.name],
      );
    }
    return out;
  };

  const walkObject = (
    node: Record<string, any>,
    resolved: TResolvedTableFieldPolicy,
    plan: TableSanitizePlan,
    currentRequested: TRequestedReadShape | undefined,
  ): any => {
    const includeAll = !currentRequested || currentRequested.includeAll === true;
    let extraDenied: Set<string> | null = null;
    const isExcludedKey = (key: string): boolean =>
      plan.alwaysDenied.has(key) ||
      (extraDenied !== null && extraDenied.has(key)) ||
      (!includeAll &&
        !currentRequested.columns?.has(key) &&
        !currentRequested.relations?.has(key));

    for (let i = 0; i < plan.dynamicColumns.length; i++) {
      const col = plan.dynamicColumns[i]!;
      if (
        !Object.prototype.hasOwnProperty.call(node, col.name) ||
        isExcludedKey(col.name)
      ) {
        continue;
      }
      const decision = decideResolvedFieldPermission(
        resolved,
        'column',
        col.name,
        node,
        col.defaultAllowed,
      );
      if (!decision.allowed) {
        if (!extraDenied) extraDenied = new Set();
        extraDenied.add(col.name);
      }
    }

    let pendingRelations: Array<{
      name: string;
      value: any;
      targetTable: string;
    }> | null = null;

    for (let i = 0; i < plan.activeRelations.length; i++) {
      const rel = plan.activeRelations[i]!;
      if (
        !Object.prototype.hasOwnProperty.call(node, rel.name) ||
        isExcludedKey(rel.name)
      ) {
        continue;
      }
      if (rel.checkPolicy) {
        const decision = decideResolvedFieldPermission(
          resolved,
          'relation',
          rel.name,
          node,
          rel.defaultAllowed,
        );
        if (!decision.allowed) {
          if (!extraDenied) extraDenied = new Set();
          extraDenied.add(rel.name);
          continue;
        }
      }
      if (rel.targetTable && node[rel.name] != null) {
        if (!pendingRelations) pendingRelations = [];
        pendingRelations.push({
          name: rel.name,
          value: node[rel.name],
          targetTable: rel.targetTable,
        });
      }
    }

    let out: Record<string, any>;
    if (includeAll && plan.alwaysDenied.size === 0 && extraDenied === null) {
      out = { ...node };
    } else {
      out = {};
      for (const key in node) {
        if (
          Object.prototype.hasOwnProperty.call(node, key) &&
          !isExcludedKey(key)
        ) {
          out[key] = node[key];
        }
      }
    }

    if (pendingRelations) {
      for (let i = 0; i < pendingRelations.length; i++) {
        const entry = pendingRelations[i]!;
        const nextVal = walk(
          entry.value,
          entry.targetTable,
          currentRequested?.deep?.[entry.name],
        );
        if (isThenable(nextVal)) {
          return finishPendingRelations(
            out,
            pendingRelations,
            i,
            nextVal,
            currentRequested,
          );
        }
        out[entry.name] = nextVal;
      }
    }

    return out;
  };

  const finishArray = async (
    node: any[],
    out: any[],
    startIndex: number,
    firstPromise: PromiseLike<any>,
    currentTable: string,
    direct: any,
    resolved: TResolvedTableFieldPolicy,
    plan: TableSanitizePlan,
    currentRequested: TRequestedReadShape | undefined,
  ): Promise<any[]> => {
    out[startIndex] = await firstPromise;
    for (let i = startIndex + 1; i < node.length; i++) {
      const item = node[i];
      if (
        item == null ||
        typeof item !== 'object' ||
        item instanceof Date ||
        Buffer.isBuffer(item)
      ) {
        out[i] = item;
      } else if (Array.isArray(item)) {
        out[i] = await walk(item, currentTable, currentRequested);
      } else {
        out[i] = await walkObject(item, resolved, plan, currentRequested);
      }
    }
    return out;
  };

  const walk = (
    node: any,
    currentTable: string,
    currentRequested: TRequestedReadShape | undefined,
  ): any => {
    if (node == null) return node;
    const direct = metadata?.tables?.get?.(currentTable);
    if (!direct) return node;

    if (Array.isArray(node)) {
      if (node.length === 0) return node;
      const planOrPromise = getTablePlan(currentTable, direct);
      const processArray = (entry: {
        resolved: TResolvedTableFieldPolicy;
        plan: TableSanitizePlan;
      }): any => {
        const out = new Array(node.length);
        for (let i = 0; i < node.length; i++) {
          const item = node[i];
          if (
            item == null ||
            typeof item !== 'object' ||
            item instanceof Date ||
            Buffer.isBuffer(item)
          ) {
            out[i] = item;
          } else if (Array.isArray(item)) {
            const nextVal = walk(item, currentTable, currentRequested);
            if (isThenable(nextVal)) {
              return finishArray(
                node,
                out,
                i,
                nextVal,
                currentTable,
                direct,
                entry.resolved,
                entry.plan,
                currentRequested,
              );
            }
            out[i] = nextVal;
          } else {
            const nextVal = walkObject(
              item,
              entry.resolved,
              entry.plan,
              currentRequested,
            );
            if (isThenable(nextVal)) {
              return finishArray(
                node,
                out,
                i,
                nextVal,
                currentTable,
                direct,
                entry.resolved,
                entry.plan,
                currentRequested,
              );
            }
            out[i] = nextVal;
          }
        }
        return out;
      };
      return isThenable(planOrPromise)
        ? Promise.resolve(planOrPromise).then(processArray)
        : processArray(planOrPromise);
    }

    if (
      typeof node !== 'object' ||
      node instanceof Date ||
      Buffer.isBuffer(node)
    ) {
      return node;
    }

    const planOrPromise = getTablePlan(currentTable, direct);
    return isThenable(planOrPromise)
      ? Promise.resolve(planOrPromise).then((entry) =>
          walkObject(node, entry.resolved, entry.plan, currentRequested),
        )
      : walkObject(
          node,
          planOrPromise.resolved,
          planOrPromise.plan,
          currentRequested,
        );
  };

  return walk(value, tableName, requested);
}

export function buildRequestedShapeFromQuery(opts: {
  fields: any;
  deep: any;
  tableName?: string;
  metadata?: any;
}): TRequestedReadShape {
  const parsed = parseRequestedFields(opts.fields);
  const relations = new Set<string>();
  const deep: Record<string, TRequestedReadShape> = {};
  const table = opts.metadata?.tables?.get?.(opts.tableName);
  for (const relation of table?.relations ?? []) {
    const name = relation.propertyName;
    if (!parsed.includeAll && !parsed.set.has(name)) continue;
    relations.add(name);
    const target = opts.metadata.tables.get(relation.targetTableName ?? relation.targetTable);
    deep[name] = { columns: new Set((target?.columns ?? []).filter((column: any) => column.isPrimary === true).map((column: any) => column.name)) };
  }
  if (opts.deep && typeof opts.deep === 'object') {
    for (const [name, entry] of Object.entries(opts.deep)) {
      relations.add(name);
      const relation = table?.relations?.find((item: any) => item.propertyName === name);
      deep[name] = buildRequestedShapeFromQuery({ fields: (entry as any)?.fields, deep: (entry as any)?.deep, tableName: relation?.targetTableName ?? relation?.targetTable, metadata: opts.metadata });
    }
  }
  return { includeAll: parsed.includeAll, columns: parsed.set, relations, deep };
}
