import type { TFieldPermissionRule } from '../../engines/cache';

export type TResolvedFieldSubjectPolicy = {
  invalidScope: boolean;
  unconditionalDecision: boolean | null;
  unconditionalTier: 3 | 4 | null;
  conditionalRules: TFieldPermissionRule[];
  conditionalFields: string[] | null;
};

export type TResolvedTableFieldPolicy = {
  empty: boolean;
  user: unknown;
  userId: string | null;
  columns: Map<string, TResolvedFieldSubjectPolicy>;
  relations: Map<string, TResolvedFieldSubjectPolicy>;
};
