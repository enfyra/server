import type { TStripUnauthorizedMutationFieldsOptions } from '../types/field-permission-mutation.types';
import {
  decideResolvedFieldPermission,
  resolveTableFieldPolicy,
} from './field-permission.util';

export async function stripUnauthorizedMutationFields({
  action,
  body,
  policyReader,
  record,
  resolvedPolicy,
  tableMeta,
  tableName,
  user,
}: TStripUnauthorizedMutationFieldsOptions): Promise<Record<string, unknown>> {
  if (user?.isRootAdmin || !tableMeta) return body;

  const resolved =
    resolvedPolicy ??
    (await resolveTableFieldPolicy(policyReader, user, tableName, action));

  let stripped = body;
  const targetRecord = action === 'update' ? record : body;
  for (const key of Object.keys(body)) {
    const column = tableMeta.columns?.find((item) => item.name === key);
    const relation = tableMeta.relations?.find(
      (item) => item.propertyName === key,
    );
    if (!column && !relation) continue;

    const decision = decideResolvedFieldPermission(
      resolved,
      column ? 'column' : 'relation',
      key,
      targetRecord,
      (column ?? relation)?.isPublished !== false,
    );
    if (decision.allowed) continue;
    if (stripped === body) stripped = { ...body };
    delete stripped[key];
  }
  return stripped;
}
