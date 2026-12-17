import type { GuardRuleNode, GuardRuleType } from '../types/guard.types';

const GUARD_RULE_COST: Record<GuardRuleType, number> = {
  ip_whitelist: 0,
  ip_blacklist: 0,
  rate_limit_by_ip: 1,
  rate_limit_by_user: 1,
  rate_limit_by_route: 1,
  rate_limit_by_operation: 1,
};

export function getGuardRuleCost(type: GuardRuleType): number {
  return GUARD_RULE_COST[type] ?? 0;
}

export function compareGuardRules(a: GuardRuleNode, b: GuardRuleNode): number {
  const costDiff = getGuardRuleCost(a.type) - getGuardRuleCost(b.type);
  if (costDiff !== 0) return costDiff;
  return a.priority - b.priority;
}
