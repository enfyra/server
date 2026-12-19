import type {
  RouteMatchResult,
  RouteMatchIndexEntry,
} from '../types/route-match.types';

export type {
  RouteMatchResult,
  RouteMatchIndexEntry,
} from '../types/route-match.types';

function decodeRouteParam(value: string): string {
  if (!value.includes('%')) return value;
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function matchLiteralSegment(
  pattern: string,
  start: number,
  end: number,
  lowerTarget: string,
): boolean {
  const segLen = end - start;
  if (segLen !== lowerTarget.length) return false;
  for (let i = 0; i < segLen; i += 1) {
    let pc = pattern.charCodeAt(start + i);
    if (pc >= 128) {
      return pattern.slice(start, end).toLowerCase() === lowerTarget;
    }
    if (pc >= 65 && pc <= 90) pc += 32;
    if (pc !== lowerTarget.charCodeAt(i)) return false;
  }
  return true;
}

function matchCandidatePattern(
  pattern: string,
  pathSegments: string[],
  pathLower: string[],
  appendIdSegment: boolean,
): { params: Record<string, string>; score: number } | null {
  const len = pattern.length;
  const pathLen = pathSegments.length;
  let pos = 0;
  let segIndex = 0;
  let score = 0;
  let params: Record<string, string> | undefined;

  while (pos < len) {
    while (pos < len && pattern.charCodeAt(pos) === 47) pos += 1;
    if (pos >= len) break;
    const start = pos;
    while (pos < len && pattern.charCodeAt(pos) !== 47) pos += 1;
    const end = pos;
    const firstChar = pattern.charCodeAt(start);

    if (firstChar === 42) {
      params ??= {};
      params.splat = pathSegments.slice(segIndex).join('/');
      return {
        params,
        score: scoreRoutePattern(appendIdSegment ? `${pattern}/:id` : pattern),
      };
    }

    if (segIndex >= pathLen) return null;

    if (firstChar === 58) {
      params ??= {};
      params[pattern.slice(start + 1, end)] = decodeRouteParam(
        pathSegments[segIndex]!,
      );
      score += 11;
    } else {
      if (!matchLiteralSegment(pattern, start, end, pathLower[segIndex]!)) {
        return null;
      }
      score += 101;
    }
    segIndex += 1;
  }

  if (appendIdSegment) {
    if (segIndex + 1 !== pathLen) return null;
    params ??= {};
    params.id = decodeRouteParam(pathSegments[segIndex]!);
    score += 11;
    return { params, score };
  }

  if (segIndex !== pathLen) return null;
  return { params: params ?? {}, score };
}

export function matchRouteInRoutes(
  routes: any[],
  method: string,
  path: string,
): RouteMatchResult | null {
  const pathSegments = splitRoutePath(normalizeRoutePath(path));
  const pathLower = pathSegments.map((segment) => segment.toLowerCase());
  const supportsImplicitId = method === 'DELETE' || method === 'PATCH';
  const maxStaticScore = pathSegments.length * 101;
  let best: {
    route: any;
    params: Record<string, string>;
    score: number;
    index: number;
  } | null = null;

  for (let i = 0; i < routes.length; i += 1) {
    const route = routes[i];
    if (!isRouteMethodAvailable(route, method)) continue;
    const routePath = route?.path;
    if (!routePath) continue;

    const primary = matchCandidatePattern(routePath, pathSegments, pathLower, false);
    if (primary && (!best || primary.score > best.score)) {
      best = { route, params: primary.params, score: primary.score, index: i };
      if (best.score === maxStaticScore) break;
    }

    if (supportsImplicitId) {
      const withId = matchCandidatePattern(routePath, pathSegments, pathLower, true);
      if (withId && (!best || withId.score > best.score)) {
        best = { route, params: withId.params, score: withId.score, index: i };
      }
    }
  }

  return best ? { route: best.route, params: best.params } : null;
}

export function matchRouteIndexEntry(
  entries: RouteMatchIndexEntry[],
  method: string,
  path: string,
): { entry: RouteMatchIndexEntry; params: Record<string, string> } | null {
  const pathSegments = splitRoutePath(normalizeRoutePath(path));
  const pathLower = pathSegments.map((segment) => segment.toLowerCase());
  const supportsImplicitId = method === 'DELETE' || method === 'PATCH';
  let best: {
    entry: RouteMatchIndexEntry;
    params: Record<string, string>;
    score: number;
    order: number;
  } | null = null;

  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i]!;
    if (!entry.methods.includes(method)) continue;
    const entryPath = entry.path;
    if (!entryPath) continue;
    const order = entry.order ?? i;

    const primary = matchCandidatePattern(entryPath, pathSegments, pathLower, false);
    if (
      primary &&
      (!best ||
        primary.score > best.score ||
        (primary.score === best.score && order < best.order))
    ) {
      best = { entry, params: primary.params, score: primary.score, order };
    }

    if (supportsImplicitId) {
      const withId = matchCandidatePattern(entryPath, pathSegments, pathLower, true);
      if (
        withId &&
        (!best ||
          withId.score > best.score ||
          (withId.score === best.score && order < best.order))
      ) {
        best = { entry, params: withId.params, score: withId.score, order };
      }
    }
  }

  return best ? { entry: best.entry, params: best.params } : null;
}

export function getRouteMethods(route: any): string[] {
  if (Array.isArray(route?.methodConfigs)) {
    return route.methodConfigs
      .filter((config: any) => config?.available === true)
      .map((config: any) => config?.method?.name ?? config?.method)
      .filter(Boolean);
  }

  const methods = route?.availableMethods ?? route?.methods;
  if (!Array.isArray(methods) || methods.length === 0) return [];
  return methods.map((item: any) => item?.name ?? item).filter(Boolean);
}

export function isRouteMethodAvailable(route: any, method: string): boolean {
  if (route?.isEnabled === false) return false;
  const configs = route?.methodConfigs;
  if (Array.isArray(configs)) {
    for (let i = 0; i < configs.length; i += 1) {
      const config = configs[i];
      if (
        config?.available === true &&
        (config.method?.name ?? config.method) === method
      ) {
        return true;
      }
    }
    return false;
  }

  const methods = route?.availableMethods ?? route?.methods;
  if (!Array.isArray(methods) || methods.length === 0) return false;
  for (let i = 0; i < methods.length; i += 1) {
    const item = methods[i];
    if ((item?.name ?? item) === method) return true;
  }
  return false;
}

export function getRouteCandidatePaths(route: any, method: string): string[] {
  const paths = [route.path];
  if (['DELETE', 'PATCH'].includes(method)) {
    paths.push(`${route.path}/:id`);
  }
  return paths.filter(Boolean);
}

export function normalizeRoutePath(path: string): string {
  if (!path) return '/';
  let normalized = path.startsWith('/') ? path : `/${path}`;
  if (normalized.length > 1 && normalized.endsWith('/')) {
    normalized = normalized.slice(0, -1);
  }
  return normalized;
}

export function matchRoutePattern(
  pattern: string,
  path: string,
): Record<string, string> | null {
  const pathSegments = splitRoutePath(path);
  const pathLower = pathSegments.map((segment) => segment.toLowerCase());
  const matched = matchCandidatePattern(pattern, pathSegments, pathLower, false);
  return matched ? matched.params : null;
}

export function scoreRoutePattern(pattern: string): number {
  const segments = splitRoutePath(normalizeRoutePath(pattern));
  return segments.reduce((score, segment) => {
    if (segment === '*' || segment.startsWith('*')) return score;
    if (segment.startsWith(':')) return score + 10;
    return score + 100;
  }, segments.length);
}

export function splitRoutePath(path: string): string[] {
  if (path === '/') return [];
  return path.split('/').filter((segment) => segment.length > 0);
}
