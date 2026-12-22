import { z } from 'zod';
import { TColumnRule } from '../../engines/cache';
import { isExactInt64 } from './int64.util';
import { isCalendarDate, isUtcDateTime } from './temporal-write.util';

const AUTO_MANAGED_COLUMNS = new Set(['id', '_id', 'createdAt', 'updatedAt']);

/**
 * Virtual (non-column) fields that specific tables accept in POST/PATCH body.
 * These are handled by custom handler logic on the server (not persisted as
 * columns on the target table). Kept explicit to preserve strict validation
 * for everything else.
 */
const TABLE_VIRTUAL_FIELDS: Record<string, string[]> = {
  enfyra_table: ['graphqlEnabled'],
  enfyra_field_permission: ['config'],
};

export interface BuildZodOpts {
  tableMeta: any;
  mode: 'create' | 'update';
  rulesForColumn: (columnId: string | number) => TColumnRule[];
  getTableMetadata: (tableName: string) => any | null;
  visited?: Set<string>;
  skipChildRelationName?: string | null;
  strict?: boolean;
}

function connectByIdSchema(): z.ZodType {
  return z.union([
    z.number(),
    z.string(),
    z.object({ id: z.union([z.number(), z.string()]) }).passthrough(),
    z.object({ _id: z.union([z.number(), z.string()]) }).passthrough(),
  ]);
}

function looseSingleRelationSchema(): z.ZodType {
  return z.union([z.number(), z.string(), z.object({}).passthrough()]);
}

function isInverseRelation(rel: any): boolean {
  return (
    rel?.isInverse === true || !!rel?.mappedBy || rel?.type === 'one-to-many'
  );
}

/**
 * A 64-bit integer arrives either as a JSON number or as a decimal string, since
 * JSON has no exact 64-bit form. A `min`/`max` rule has to hold on both branches,
 * so the bound is rebuilt per branch instead of being skipped for the union. A
 * plain string column keeps the old behavior: a numeric bound on it is a type
 * mismatch, not a request to compare the string numerically.
 */
function applyNumericBound(
  schema: z.ZodType,
  ruleType: 'min' | 'max',
  value: number,
  message?: string,
): z.ZodType {
  if (schema instanceof z.ZodNumber) {
    if (message) {
      return schema.refine(
        (n) => (ruleType === 'min' ? n >= value : n <= value),
        { message },
      );
    }
    return ruleType === 'min' ? schema.min(value) : schema.max(value);
  }
  if (!(schema instanceof z.ZodUnion)) return schema;
  const branches = schema.options;
  if (!branches.some((branch: any) => branch instanceof z.ZodNumber)) {
    return schema;
  }
  const bound = (branch: any): z.ZodType => {
    if (branch instanceof z.ZodNumber) {
      if (message) {
        return branch.refine(
          (n) => (ruleType === 'min' ? n >= value : n <= value),
          { message },
        );
      }
      return ruleType === 'min' ? branch.min(value) : branch.max(value);
    }
    if (branch instanceof z.ZodString) {
      return branch.refine(
        (text) =>
          ruleType === 'min' ? Number(text) >= value : Number(text) <= value,
        {
          message:
            message ||
            `must be ${ruleType === 'min' ? 'at least' : 'at most'} ${value}`,
        },
      );
    }
    return branch;
  };
  return z.union(branches.map(bound) as [z.ZodType, ...z.ZodType[]]);
}

function buildColumnZod(
  col: any,
  mode: 'create' | 'update',
  rulesForColumn: (columnId: string | number) => TColumnRule[],
): z.ZodType | null {
  if (col.isPrimary) return null;
  if (col.isGenerated && col.isNullable === false) return z.any().optional();
  if (AUTO_MANAGED_COLUMNS.has(col.name)) return null;
  if (mode === 'update' && col.isUpdatable === false) return null;

  const columnId = col.id ?? col._id;
  const rules = (columnId != null ? rulesForColumn(columnId) : []).filter(
    (r) => r.isEnabled !== false,
  );

  let s: z.ZodType;
  switch (col.type) {
    case 'int':
      s = z.number().int();
      break;
    case 'bigint':
    case 'long':
      s = z.union([z.number(), z.string()]).refine(isExactInt64, 'Expected an exact signed 64-bit integer');
      break;
    case 'float':
    case 'double':
    case 'decimal':
      s = z.number();
      break;
    case 'boolean':
    case 'bool':
      s = z.boolean();
      break;
    case 'varchar':
    case 'string': {
      let base = z.string();
      const maxLen =
        typeof col.options === 'object' &&
        col.options !== null &&
        typeof col.options.length === 'number'
          ? col.options.length
          : null;
      if (maxLen !== null) base = base.max(maxLen);
      s = base;
      break;
    }
    case 'text':
    case 'longtext':
    case 'richtext':
    case 'code':
      s = z.string();
      break;
    case 'date':
      s = z.string().refine(isCalendarDate, 'Expected a valid calendar date in YYYY-MM-DD format');
      break;
    case 'datetime':
    case 'timestamp':
      s = z.union([z.string(), z.date()]).refine(isUtcDateTime, 'Expected a valid UTC datetime ending in Z');
      break;
    case 'uuid':
      s = z.string().uuid();
      break;
    case 'objectId':
    case 'ObjectId':
    case 'objectid':
      s = z.string();
      break;
    case 'enum': {
      const opts = Array.isArray(col.options) ? col.options : [];
      if (opts.length > 0) s = z.enum(opts as [string, ...string[]]);
      else s = z.string();
      break;
    }
    case 'array-select': {
      const opts = Array.isArray(col.options) ? col.options : [];
      s =
        opts.length > 0
          ? z.array(z.enum(opts as [string, ...string[]]))
          : z.array(z.string());
      break;
    }
    case 'object':
      s = z.record(z.string(), z.any());
      break;
    case 'array':
      s = z.array(z.any());
      break;
    case 'simple-json':
    case 'json':
      s = z.any();
      break;
    default:
      s = z.any();
      break;
  }

  for (const rule of rules) {
    const customMessage =
      typeof rule.message === 'string' && rule.message.trim().length > 0
        ? rule.message.trim()
        : undefined;
    switch (rule.ruleType) {
      case 'min':
      case 'max': {
        const v = rule.value?.v;
        if (typeof v === 'number') {
          s = applyNumericBound(s, rule.ruleType, v, customMessage);
        }
        break;
      }
      case 'minLength':
      case 'maxLength': {
        const v = rule.value?.v;
        if (typeof v === 'number' && s instanceof z.ZodString) {
          if (customMessage) {
            s = s.refine(
              (val) => (rule.ruleType === 'minLength' ? val.length >= v : val.length <= v),
              { message: customMessage },
            );
          } else {
            s = rule.ruleType === 'minLength' ? s.min(v) : s.max(v);
          }
        }
        break;
      }
      case 'pattern': {
        const pat = rule.value?.v;
        const flags = rule.value?.flags;
        if (typeof pat === 'string' && s instanceof z.ZodString) {
          try {
            const re = new RegExp(pat, flags);
            s = customMessage
              ? s.refine((val) => re.test(val), { message: customMessage })
              : s.regex(re);
          } catch {}
        }
        break;
      }
      case 'format': {
        const fmt = rule.value?.v;
        if (s instanceof z.ZodString) {
          const check =
            fmt === 'email'
              ? z.string().email()
              : fmt === 'url'
                ? z.string().url()
                : fmt === 'uuid'
                  ? z.string().uuid()
                  : fmt === 'datetime'
                    ? z.string().datetime()
                    : null;
          if (check) {
            s = customMessage
              ? s.refine((val) => check.safeParse(val).success, { message: customMessage })
              : s.pipe(check);
          }
        }
        break;
      }
      case 'minItems':
      case 'maxItems': {
        const v = rule.value?.v;
        if (typeof v === 'number' && s instanceof z.ZodArray) {
          if (customMessage) {
            s = s.refine(
              (arr) => (rule.ruleType === 'minItems' ? arr.length >= v : arr.length <= v),
              { message: customMessage },
            );
          } else {
            s = rule.ruleType === 'minItems' ? s.min(v) : s.max(v);
          }
        }
        break;
      }
    }
  }

  const isNullable = col.isNullable !== false;
  if (isNullable) s = s.nullable();
  const hasDefault =
    col.defaultValue !== undefined && col.defaultValue !== null;
  const makeOptional = mode === 'update' || isNullable || hasDefault;
  if (makeOptional) s = s.optional();

  return s;
}

function buildRelationZod(
  rel: any,
  mode: 'create' | 'update',
  ctx: Required<
    Pick<BuildZodOpts, 'rulesForColumn' | 'getTableMetadata' | 'visited'>
  >,
): z.ZodType | null {
  // NOTE: `isUpdatable=false` on a relation semantically means the LINK can't
  // be swapped out, but nested CRUD through the relation may still be allowed
  // (e.g. enfyra_table.columns is not-updatable as a link but server PATCH
  // handles nested column changes). Don't filter here; server enforces.

  const targetName = rel.targetTableName || rel.targetTable;
  const isInverse = rel.mappedBy || rel.isInverse;
  const targetMeta = targetName ? ctx.getTableMetadata(targetName) : null;

  const canCascade =
    !!targetMeta &&
    targetMeta.validateBody === true &&
    !ctx.visited.has(targetName);

  switch (rel.type) {
    case 'one-to-one': {
      if (isInverse) return z.any().nullable().optional();
      if (canCascade) {
        const nested = buildZodFromMetadata({
          tableMeta: targetMeta,
          mode: 'create',
          rulesForColumn: ctx.rulesForColumn,
          getTableMetadata: ctx.getTableMetadata,
          visited: ctx.visited,
          skipChildRelationName: rel.mappedBy ?? null,
          strict: false,
        });
        return z.union([connectByIdSchema(), nested]).nullable().optional();
      }
      return looseSingleRelationSchema().nullable().optional();
    }
    case 'many-to-one': {
      if (canCascade) {
        const nested = buildZodFromMetadata({
          tableMeta: targetMeta,
          mode: 'create',
          rulesForColumn: ctx.rulesForColumn,
          getTableMetadata: ctx.getTableMetadata,
          visited: ctx.visited,
          skipChildRelationName: rel.mappedBy ?? null,
          strict: false,
        });
        return z.union([connectByIdSchema(), nested]).nullable().optional();
      }
      return looseSingleRelationSchema().nullable().optional();
    }
    case 'many-to-many': {
      if (canCascade) {
        const nested = buildZodFromMetadata({
          tableMeta: targetMeta,
          mode: 'create',
          rulesForColumn: ctx.rulesForColumn,
          getTableMetadata: ctx.getTableMetadata,
          visited: ctx.visited,
          skipChildRelationName: rel.mappedBy ?? null,
          strict: false,
        });
        return z.array(z.union([connectByIdSchema(), nested])).optional();
      }
      return z.array(connectByIdSchema()).optional();
    }
    case 'one-to-many': {
      if (canCascade) {
        const nested = buildZodFromMetadata({
          tableMeta: targetMeta,
          mode: 'create',
          rulesForColumn: ctx.rulesForColumn,
          getTableMetadata: ctx.getTableMetadata,
          visited: ctx.visited,
          skipChildRelationName: rel.mappedBy ?? null,
          strict: false,
        });
        return z.array(z.union([connectByIdSchema(), nested])).optional();
      }
      return z.array(z.unknown()).optional();
    }
    default:
      return null;
  }
}

export function buildZodFromMetadata(opts: BuildZodOpts): z.ZodObject<any> {
  const { tableMeta, mode, rulesForColumn, getTableMetadata } = opts;
  const visited = opts.visited ?? new Set<string>();
  const skipChildRelationName = opts.skipChildRelationName ?? null;

  if (tableMeta?.name) visited.add(tableMeta.name);

  // Admin UIs often echo auto-managed fields back in PATCH payloads. Accept
  // them silently (server ignores these; they're not user-writable).
  const autoManagedSchema: Record<string, z.ZodType> = {};
  for (const name of AUTO_MANAGED_COLUMNS) {
    autoManagedSchema[name] = z.any().optional();
  }

  // Whitelisted virtual fields per system table (handled by custom handlers).
  const virtualFields = TABLE_VIRTUAL_FIELDS[tableMeta?.name] || [];
  for (const f of virtualFields) {
    autoManagedSchema[f] = z.any().optional();
  }

  // Collect FK columns to skip:
  // 1. Back-reference FK when cascading (server auto-sets)
  // 2. Every FK of owning relations — the relation propertyName is the public
  //    interface (user sends `column: {id}`, not `columnId`). relation-
  //    transformer derives FK from relation payload.
  const skipFkColumns = new Set<string>();
  if (skipChildRelationName) {
    const backRel = (tableMeta?.relations || []).find(
      (r: any) => r.propertyName === skipChildRelationName,
    );
    if (backRel?.foreignKeyColumn) skipFkColumns.add(backRel.foreignKeyColumn);
  }
  for (const rel of tableMeta?.relations || []) {
    if (rel?.foreignKeyColumn && !isInverseRelation(rel)) {
      skipFkColumns.add(rel.foreignKeyColumn);
    }
  }

  const shape: Record<string, z.ZodType> = { ...autoManagedSchema };

  for (const col of tableMeta?.columns || []) {
    if (skipFkColumns.has(col.name)) continue;
    const s = buildColumnZod(col, mode, rulesForColumn);
    if (s) shape[col.name] = s;
  }

  for (const rel of tableMeta?.relations || []) {
    if (skipChildRelationName && rel.propertyName === skipChildRelationName)
      continue;
    const s = buildRelationZod(rel, mode, {
      rulesForColumn,
      getTableMetadata,
      visited,
    });
    if (s) shape[rel.propertyName] = s;
  }

  const isStrict = opts.strict !== false;
  return isStrict ? z.object(shape).strict() : z.object(shape).passthrough();
}
