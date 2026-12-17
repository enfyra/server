import { Logger } from '../../../shared/logger';
import {
  compileCidrList,
  isParsedIpInCompiledRanges,
  parseIpAddress,
} from '../../../shared/utils/ip-address.util';
import type { ParsedIpAddress } from '../../../shared/types/ip-address.types';
import { getGuardRuleCost } from '../utils/guard-rule-cost.util';
import { RateLimitService, RateLimitResult } from './rate-limit.service';
import type {
  GuardNode,
  GuardRuleNode,
  GuardEvalContext,
  GuardRateLimitScope,
  GuardRateLimitDetails,
  GuardIpRejectDetails,
  GuardRejectDetails,
  GuardRejectInfo,
  GuardRateLimitSnapshot,
  GuardEvaluationResult,
} from '../types/guard.types';

export type {
  GuardEvalContext,
  GuardRejectReason,
  GuardRateLimitScope,
  GuardRateLimitDetails,
  GuardIpRejectDetails,
  GuardRejectDetails,
  GuardRejectInfo,
  GuardRateLimitSnapshot,
  GuardEvaluationResult,
} from '../types/guard.types';

const RATE_LIMIT_SCOPE_BY_RULE: Record<string, GuardRateLimitScope> = {
  rate_limit_by_ip: 'ip',
  rate_limit_by_user: 'user',
  rate_limit_by_route: 'route',
  rate_limit_by_operation: 'operation',
};

function buildGuardHeaders(
  details: GuardRejectDetails,
): Record<string, string> {
  const headers: Record<string, string> = {
    'X-Enfyra-Guard-Reason': details.reason,
    'X-Enfyra-Guard-Error-Code': errorCodeForDetails(details),
  };
  if (details.reason === 'rate_limit') {
    headers['Retry-After'] = String(details.retryAfterSeconds);
    headers['x-should-retry'] = 'true';
    headers['X-RateLimit-Limit'] = String(details.limit);
    headers['X-RateLimit-Remaining'] = String(details.remaining);
    headers['X-RateLimit-Reset'] = String(details.resetAt);
    headers['X-RateLimit-Window'] = String(details.windowSeconds);
    headers['X-RateLimit-Scope'] = details.scope;
    headers['X-RateLimit-Used'] = String(
      Math.max(0, details.limit - details.remaining),
    );
    headers['X-Enfyra-Guard-Scope'] = details.scope;
  }
  return headers;
}

function errorCodeForDetails(details: GuardRejectDetails): string {
  switch (details.reason) {
    case 'rate_limit':
      return 'RATE_LIMIT_EXCEEDED';
    case 'ip_not_allowed':
      return 'IP_NOT_ALLOWED';
    case 'ip_blocked':
      return 'IP_BLOCKED';
  }
}

export class GuardEvaluatorService {
  private readonly logger = new Logger(GuardEvaluatorService.name);
  private readonly rateLimitService: RateLimitService;

  constructor(deps: { rateLimitService: RateLimitService }) {
    this.rateLimitService = deps.rateLimitService;
  }

  async evaluateGuard(
    guard: GuardNode,
    evalCtx: GuardEvalContext,
  ): Promise<GuardEvaluationResult> {
    const rateLimitSnapshots: GuardRateLimitSnapshot[] = [];
    const ipState: { resolved: boolean; parsed: ParsedIpAddress | null } = {
      resolved: false,
      parsed: null,
    };
    const getParsedIp = (): ParsedIpAddress | null => {
      if (!ipState.resolved) {
        ipState.resolved = true;
        ipState.parsed = parseIpAddress(evalCtx.clientIp);
      }
      return ipState.parsed;
    };
    const result = await this.evaluateNode(
      guard,
      evalCtx,
      guard.name,
      rateLimitSnapshots,
      guard.tableName,
      getParsedIp,
    );
    return {
      reject: result === 'allow' || result === 'skip' ? null : result,
      rateLimitSnapshots,
    };
  }

  private async evaluateNode(
    node: GuardNode,
    evalCtx: GuardEvalContext,
    rootName: string,
    rateLimitSnapshots: GuardRateLimitSnapshot[],
    targetTableName: string | null,
    getParsedIp: () => ParsedIpAddress | null,
  ): Promise<'allow' | 'skip' | GuardRejectInfo> {
    const rules =
      node.rulesSorted || node.rules.length <= 1
        ? node.rules
        : [...node.rules].sort(
            (a, b) => getGuardRuleCost(a.type) - getGuardRuleCost(b.type),
          );

    let hasEnabledChild = false;
    for (const child of node.children) {
      if (child.isEnabled) {
        hasEnabledChild = true;
        break;
      }
    }
    if (rules.length === 0 && !hasEnabledChild) return 'skip';

    if (node.combinator === 'and') {
      let evaluatedAny = false;
      for (const rule of rules) {
        const res = await this.evaluateRule(
          rule,
          evalCtx,
          rootName,
          rateLimitSnapshots,
          targetTableName,
          getParsedIp,
        );
        if (res === 'skip') continue;
        evaluatedAny = true;
        if (res !== 'allow') return res;
      }
      if (hasEnabledChild) {
        for (const child of node.children) {
          if (!child.isEnabled) continue;
          const res = await this.evaluateNode(
            child,
            evalCtx,
            rootName,
            rateLimitSnapshots,
            targetTableName,
            getParsedIp,
          );
          if (res === 'skip') continue;
          evaluatedAny = true;
          if (res !== 'allow') return res;
        }
      }
      return evaluatedAny ? 'allow' : 'skip';
    }

    let lastReject: GuardRejectInfo | null = null;
    for (const rule of rules) {
      const res = await this.evaluateRule(
        rule,
        evalCtx,
        rootName,
        rateLimitSnapshots,
        targetTableName,
        getParsedIp,
      );
      if (res === 'skip') continue;
      if (res === 'allow') return 'allow';
      lastReject = res;
    }
    if (hasEnabledChild) {
      for (const child of node.children) {
        if (!child.isEnabled) continue;
        const res = await this.evaluateNode(
          child,
          evalCtx,
          rootName,
          rateLimitSnapshots,
          targetTableName,
          getParsedIp,
        );
        if (res === 'skip') continue;
        if (res === 'allow') return 'allow';
        lastReject = res;
      }
    }
    return lastReject ?? 'skip';
  }

  private async evaluateRule(
    rule: GuardRuleNode,
    evalCtx: GuardEvalContext,
    guardName: string,
    rateLimitSnapshots: GuardRateLimitSnapshot[],
    targetTableName: string | null,
    getParsedIp: () => ParsedIpAddress | null,
  ): Promise<'allow' | 'skip' | GuardRejectInfo> {
    if (rule.userIds.length > 0) {
      if (!evalCtx.userId || !rule.userIds.includes(evalCtx.userId)) {
        return 'skip';
      }
    }

    switch (rule.type) {
      case 'rate_limit_by_ip':
        return this.evalRateLimit(
          `guard_rule:${rule.id}:ip:${getParsedIp()?.canonical ?? 'unknown'}`,
          rule,
          guardName,
          rateLimitSnapshots,
        );
      case 'rate_limit_by_user':
        return this.evalRateLimit(
          `guard_rule:${rule.id}:user:${evalCtx.userId || 'anonymous'}`,
          rule,
          guardName,
          rateLimitSnapshots,
        );
      case 'rate_limit_by_route':
        return this.evalRateLimit(
          `guard_rule:${rule.id}:route:${evalCtx.routePath}`,
          rule,
          guardName,
          rateLimitSnapshots,
        );
      case 'rate_limit_by_operation':
        return this.evalRateLimit(
          `guard_rule:${rule.id}:operation:${targetTableName || '*'}:${evalCtx.operation || '*'}`,
          rule,
          guardName,
          rateLimitSnapshots,
        );
      case 'ip_whitelist':
        return this.evalIpWhitelist(getParsedIp, rule, guardName);
      case 'ip_blacklist':
        return this.evalIpBlacklist(getParsedIp, rule, guardName);
      default:
        return 'skip';
    }
  }

  private async evalRateLimit(
    key: string,
    rule: GuardRuleNode,
    guardName: string,
    rateLimitSnapshots: GuardRateLimitSnapshot[],
  ): Promise<'allow' | 'skip' | GuardRejectInfo> {
    const { maxRequests, perSeconds } = rule.config || {};
    if (!maxRequests || !perSeconds) return 'skip';

    const result: RateLimitResult = await this.rateLimitService.check(key, {
      maxRequests,
      perSeconds,
    });

    const scope = RATE_LIMIT_SCOPE_BY_RULE[rule.type] ?? 'ip';
    rateLimitSnapshots.push({
      ruleId: rule.id,
      scope,
      limit: result.limit,
      remaining: result.remaining,
      windowSeconds: result.window,
      resetAt: result.resetAt,
    });

    if (result.allowed) return 'allow';

    const details: GuardRateLimitDetails = {
      reason: 'rate_limit',
      scope,
      limit: result.limit,
      remaining: result.remaining,
      windowSeconds: result.window,
      retryAfterSeconds: result.retryAfter,
      resetAt: result.resetAt,
    };

    return {
      guardName,
      ruleType: rule.type,
      statusCode: 429,
      errorCode: 'RATE_LIMIT_EXCEEDED',
      message: 'Too Many Requests',
      details,
      headers: buildGuardHeaders(details),
    };
  }

  private evalIpWhitelist(
    getParsedIp: () => ParsedIpAddress | null,
    rule: GuardRuleNode,
    guardName: string,
  ): 'allow' | 'skip' | GuardRejectInfo {
    const ips: string[] = rule.config?.ips || [];
    if (ips.length === 0) return 'skip';

    if (this.matchIp(getParsedIp(), ips, rule)) return 'allow';

    const details: GuardIpRejectDetails = {
      reason: 'ip_not_allowed',
    };
    return {
      guardName,
      ruleType: rule.type,
      statusCode: 403,
      errorCode: 'IP_NOT_ALLOWED',
      message: 'Forbidden',
      details,
      headers: buildGuardHeaders(details),
    };
  }

  private evalIpBlacklist(
    getParsedIp: () => ParsedIpAddress | null,
    rule: GuardRuleNode,
    guardName: string,
  ): 'allow' | 'skip' | GuardRejectInfo {
    const ips: string[] = rule.config?.ips || [];
    if (ips.length === 0) return 'skip';

    if (!this.matchIp(getParsedIp(), ips, rule)) return 'allow';

    const details: GuardIpRejectDetails = {
      reason: 'ip_blocked',
    };
    return {
      guardName,
      ruleType: rule.type,
      statusCode: 403,
      errorCode: 'IP_BLOCKED',
      message: 'Forbidden',
      details,
      headers: buildGuardHeaders(details),
    };
  }

  private matchIp(
    parsed: ParsedIpAddress | null,
    patterns: string[],
    rule: GuardRuleNode,
  ): boolean {
    if (!parsed) return false;
    const ranges = rule.compiledIps ?? compileCidrList(patterns);
    return isParsedIpInCompiledRanges(parsed, ranges);
  }
}
