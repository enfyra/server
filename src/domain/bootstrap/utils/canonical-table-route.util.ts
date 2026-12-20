import type {
  CanonicalCrudOperation,
  CanonicalPostHookMode,
} from '../../../shared/types/dynamic-context.types';

export function isCanonicalTableRoutePath(
  path: string | undefined,
  tableName: string | undefined,
): boolean {
  if (!path || !tableName) return false;
  const normalized = path.replace(/^\/+|\/+$/g, '');
  if (!normalized || normalized.includes('/')) return false;
  return normalized === tableName;
}

export const DEFAULT_REST_HANDLER_LOGIC: Record<string, string> = {
  GET: 'return await @REPOS.main.find();',
  POST: 'return await @REPOS.main.create({ data: @BODY });',
  PATCH: 'return await @REPOS.main.update({ id: @PARAMS.id, data: @BODY });',
  DELETE: 'return await @REPOS.main.delete({ id: @PARAMS.id });',
};

const TRAILING_SRC_TAG_RE = /\s*\/\*@enfyra:src:[0-9a-f]+\*\/\s*$/;

const CANONICAL_COMPILED_HANDLERS = new Map<string, CanonicalCrudOperation>([
  ['return await $ctx.$repos.main.find()', 'find'],
  ['return await $ctx.$repos.main.create({ data: $ctx.$body })', 'create'],
  ['return await $ctx.$repos.main.create({data:$ctx.$body})', 'create'],
  ['return await $ctx.$repos.main.update({ id: $ctx.$params.id, data: $ctx.$body })', 'update'],
  ['return await $ctx.$repos.main.update({id:$ctx.$params.id,data:$ctx.$body})', 'update'],
  ['return await $ctx.$repos.main.delete({ id: $ctx.$params.id })', 'delete'],
  ['return await $ctx.$repos.main.delete({id:$ctx.$params.id})', 'delete'],
]);

const CANONICAL_DEFAULT_RESPONSE_POST_HOOKS = new Set([
  "$ctx.$data={statusCode:$ctx.$statusCode,...$ctx.$data,message:'Success'}",
  '$ctx.$data={statusCode:$ctx.$statusCode,...$ctx.$data,message:"Success"}',
]);

export function resolveCanonicalCrudOperation(
  compiledCode: string | null | undefined,
): CanonicalCrudOperation | null {
  if (typeof compiledCode !== 'string' || compiledCode.length === 0) return null;
  let normalized = compiledCode.replace(TRAILING_SRC_TAG_RE, '').trim();
  if (normalized.endsWith(';')) normalized = normalized.slice(0, -1).trim();
  if (!normalized) return null;
  const direct = CANONICAL_COMPILED_HANDLERS.get(normalized);
  if (direct) return direct;
  const collapsed = normalized
    .replace(/\s+/g, ' ')
    .replace(/\s*([{}():,])\s*/g, '$1');
  if (collapsed === 'return await $ctx.$repos.main.find()') return 'find';
  if (collapsed === 'return await $ctx.$repos.main.create({data:$ctx.$body})') return 'create';
  if (collapsed === 'return await $ctx.$repos.main.update({id:$ctx.$params.id,data:$ctx.$body})') return 'update';
  if (collapsed === 'return await $ctx.$repos.main.delete({id:$ctx.$params.id})') return 'delete';
  return null;
}

export function isCanonicalDefaultResponsePostHook(
  compiledCode: string | null | undefined,
): boolean {
  if (typeof compiledCode !== 'string' || compiledCode.length === 0) return false;
  let normalized = compiledCode.replace(TRAILING_SRC_TAG_RE, '').trim();
  if (normalized.endsWith(';')) normalized = normalized.slice(0, -1).trim();
  if (!normalized) return false;
  const collapsed = normalized
    .replace(/\s+/g, ' ')
    .replace(/\s*([={}:,])\s*/g, '$1');
  return CANONICAL_DEFAULT_RESPONSE_POST_HOOKS.has(collapsed);
}

export function resolveCanonicalPostHookMode(
  postHooks: ReadonlyArray<{ code?: string | null }> | null | undefined,
): CanonicalPostHookMode | null {
  if (!Array.isArray(postHooks) || postHooks.length === 0) return 'none';
  let singleCode: string | null = null;
  let count = 0;
  for (let i = 0; i < postHooks.length; i += 1) {
    const code = postHooks[i]?.code;
    if (typeof code === 'string' && code.trim().length > 0) {
      count += 1;
      if (count > 1) return null;
      singleCode = code;
    }
  }
  if (count === 0) return 'none';
  return isCanonicalDefaultResponsePostHook(singleCode) ? 'default_response' : null;
}
