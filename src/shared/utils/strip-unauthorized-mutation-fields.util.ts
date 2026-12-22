import { getForeignKeyColumnName } from '@enfyra/kernel';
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
    const directRelation = tableMeta.relations?.find(
      (item) => item.propertyName === key,
    );
    const fkRelation = !directRelation
      ? tableMeta.relations?.find(
          (item: any) =>
            (item.type === 'many-to-one' ||
              (item.type === 'one-to-one' && !item.isInverse && !item.mappedBy)) &&
            (item.foreignKeyColumn || getForeignKeyColumnName(item.propertyName)) === key,
        )
      : undefined;
    const relation = directRelation ?? fkRelation;
    if (!column && !relation) continue;

    let allowed = true;
    if (column && !directRelation) {
      const colDecision = decideResolvedFieldPermission(
        resolved,
        'column',
        key,
        targetRecord,
        column.isPublished !== false,
      );
      if (!colDecision.allowed) allowed = false;
    }
    if (allowed && relation) {
      const relDecision = decideResolvedFieldPermission(
        resolved,
        'relation',
        relation.propertyName,
        targetRecord,
        relation.isPublished !== false,
      );
      if (!relDecision.allowed) allowed = false;
    }
    if (allowed) continue;
    if (stripped === body) stripped = { ...body };
    delete stripped[key];
  }
  return stripped;
}
