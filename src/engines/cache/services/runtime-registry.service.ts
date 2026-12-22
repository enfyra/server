import { EventEmitter2 } from 'eventemitter2';
import { Logger } from '../../../shared/logger';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { prepareFieldPermissionCondition } from '../../../shared/utils/field-permission-condition.util';
import {
  CACHE_EVENTS,
  CACHE_IDENTIFIERS,
  isMetadataTable,
} from '../../../shared/utils/cache-events.constants';
import {
  DEFAULT_MAX_QUERY_DEPTH,
  DEFAULT_MAX_REQUEST_BODY_SIZE_MB,
  DEFAULT_MAX_UPLOAD_FILE_SIZE_MB,
} from '../../../shared/utils/constant';
import type { EnfyraMetadata } from './metadata-cache.service';
import type {
  GuardCache,
  GuardNode,
  GuardPosition,
} from '../types/guard.types';
import type { GraphqlOperationName } from '../../../shared/types/graphql.types';
import type { OAuthConfig } from './oauth-config-cache-builder.service';
import type { CorsOriginPolicy } from './cors-origin-cache-builder.service';
import type { FlowDefinition } from '../../../shared/types/flow.types';
import type { SharedHelperDefinition } from '../../../shared/types/shared-helper.types';
import type {
  TCompiledFieldPolicy,
  TFieldPermissionAction,
} from './field-permission-cache-builder.service';
import type { TColumnRule } from './column-rule-cache-builder.service';
import type {
  WebSocketEvent,
  WebSocketGateway,
} from './websocket-cache-builder.service';
import { summarizeCacheValue } from '../../../shared/cache-verbose-trace';
import {
  getRouteMethods,
  isRouteMethodAvailable,
  matchRouteInRoutes,
  normalizeRoutePath,
  splitRoutePath,
} from '../../../shared/utils/route-match.util';
import type { RouteMatchResult } from '../../../shared/types/route-match.types';
import type {
  FolderNode,
  FolderTreeCache,
  RuntimeCacheIdentifier,
  RuntimeRegistryEntry,
  RuntimeRegistrySnapshot,
  SettingData,
  TGqlDefinition,
} from '../types/runtime-registry.types';

export interface RuntimeCacheViewSource {
  getCacheAsync?: () => Promise<unknown>;
  getCacheReadOnlyAsync?: () => Promise<unknown>;
  getMetadata?: () => Promise<unknown>;
  getMetadataReadOnly?: () => Promise<unknown>;
  getRawCache?: () => unknown;
  usesSharedRuntimeCache?: () => boolean;
}

type CompiledRouteIndex = {
  staticRoutes: Map<string, any>;
  implicitIdRoutes: Map<string, any>;
  dynamicRoutes: any[];
};

const EMPTY_GUARDS: GuardNode[] = [];
const EMPTY_POLICIES: TCompiledFieldPolicy[] = [];

function buildCompiledRouteIndex(routes: any[]): CompiledRouteIndex {
  const staticRoutes = new Map<string, any>();
  const implicitIdRoutes = new Map<string, any>();
  const dynamicRoutes: any[] = [];

  for (let i = 0; i < routes.length; i += 1) {
    const route = routes[i];
    if (!route || route.isEnabled === false || !route.path) continue;
    const rawPath = String(route.path);
    const isDynamic = rawPath.includes(':') || rawPath.includes('*');
    if (isDynamic) {
      dynamicRoutes.push(route);
      continue;
    }
    const methods = getRouteMethods(route);
    if (methods.length === 0) continue;
    const segments = splitRoutePath(normalizeRoutePath(rawPath));
    const lowerKey = segments.length > 0 ? `/${segments.map((s) => s.toLowerCase()).join('/')}` : '/';
    for (const method of methods) {
      const staticKey = `${method}:${lowerKey}`;
      if (!staticRoutes.has(staticKey)) {
        staticRoutes.set(staticKey, route);
      }
      if (method === 'PATCH' || method === 'DELETE') {
        if (!implicitIdRoutes.has(staticKey)) {
          implicitIdRoutes.set(staticKey, route);
        }
      }
    }
  }

  return { staticRoutes, implicitIdRoutes, dynamicRoutes };
}

export class RuntimeRegistryService {
  private readonly logger = new Logger(RuntimeRegistryService.name);
  private readonly eventEmitter: EventEmitter2 | undefined;
  private readonly entries = new Map<
    RuntimeCacheIdentifier,
    RuntimeRegistryEntry
  >();
  private readonly publishStates = new Map<
    RuntimeCacheIdentifier,
    RuntimeRegistryEntry
  >();
  private routeIndex: CompiledRouteIndex | null = null;
  private sharedHelperMentionsRawBody = false;
  private initialized = false;

  constructor(deps: { eventEmitter?: EventEmitter2; lazyRef?: unknown } = {}) {
    this.eventEmitter = deps.eventEmitter;
  }

  init(): void {
    if (this.initialized) return;
    this.initialized = true;
  }

  async publishFromCache(
    identifier: RuntimeCacheIdentifier,
    service: RuntimeCacheViewSource,
  ): Promise<RuntimeRegistrySnapshot> {
    const snapshot = await this.stageSnapshotFromCache(identifier, service);
    this.activateSnapshots([snapshot]);
    return snapshot;
  }

  async stageSnapshotFromCache(
    identifier: RuntimeCacheIdentifier,
    service: RuntimeCacheViewSource,
  ): Promise<RuntimeRegistrySnapshot> {
    const nextVersion = (this.entries.get(identifier)?.version ?? 0) + 1;
    this.publishStates.set(identifier, {
      identifier,
      version: nextVersion,
      status: 'building',
    });

    try {
      const allowReadOnly = identifier !== CACHE_IDENTIFIERS.FIELD_PERMISSION;
      const data =
        allowReadOnly && typeof service.getCacheReadOnlyAsync === 'function'
          ? await service.getCacheReadOnlyAsync()
          : typeof service.getCacheAsync === 'function'
            ? await service.getCacheAsync()
            : allowReadOnly && typeof service.getMetadataReadOnly === 'function'
              ? await service.getMetadataReadOnly()
              : typeof service.getMetadata === 'function'
                ? await service.getMetadata()
                : service.getRawCache?.();
      if (data === undefined) {
        throw new Error(`Cache ${identifier} did not return active data`);
      }
      const isSharedRead =
        typeof service.usesSharedRuntimeCache === 'function' &&
        service.usesSharedRuntimeCache() === true;
      const snapshotData = isSharedRead ? data : this.cloneRuntimeData(data);
      if (identifier === CACHE_IDENTIFIERS.FIELD_PERMISSION) {
        const policies = snapshotData as Map<string, TCompiledFieldPolicy>;
        for (const policy of policies.values()) {
          for (const rule of policy.rules) {
            prepareFieldPermissionCondition(rule.condition);
          }
        }
      }
      this.logger.verbose(
        `runtime-cache phase=staged id=${identifier} version=${nextVersion} shape=${summarizeCacheValue(snapshotData)}`,
      );
      const activatedAt = new Date().toISOString();
      return {
        identifier,
        version: nextVersion,
        activatedAt,
        data: snapshotData,
      };
    } catch (error) {
      const message = getErrorMessage(error);
      this.publishStates.set(identifier, {
        identifier,
        version: nextVersion,
        status: 'failed',
        failedAt: new Date().toISOString(),
        error: message,
      });
      this.logger.error(
        `Failed to publish runtime cache ${identifier}: ${message}`,
      );
      throw error;
    }
  }

  activateSnapshots(snapshots: RuntimeRegistrySnapshot[]): void {
    const activatedAt = new Date().toISOString();
    for (const snapshot of snapshots) {
      const entry: RuntimeRegistryEntry = {
        identifier: snapshot.identifier,
        version: snapshot.version,
        status: 'activated',
        activatedAt,
        data: snapshot.data,
      };
      this.entries.set(snapshot.identifier, entry);
      this.publishStates.set(snapshot.identifier, entry);
      if (snapshot.identifier === CACHE_IDENTIFIERS.ROUTE) {
        const routes = (snapshot.data as { routes?: any[] } | undefined)?.routes ?? [];
        this.routeIndex = buildCompiledRouteIndex(routes);
      } else if (snapshot.identifier === CACHE_IDENTIFIERS.HELPER) {
        const helpers = (snapshot.data as SharedHelperDefinition[] | undefined) ?? [];
        this.sharedHelperMentionsRawBody = helpers.some(
          (helper) =>
            helper?.isEnabled === true &&
            typeof helper.code === 'string' &&
            helper.code.includes('rawBody'),
        );
      }
      this.logger.verbose(
        `runtime-cache phase=activated id=${snapshot.identifier} version=${snapshot.version} shape=${summarizeCacheValue(snapshot.data)}`,
      );
    }

    for (const snapshot of snapshots) {
      this.eventEmitter?.emit(CACHE_EVENTS.RUNTIME_CACHE_ACTIVATED, {
        identifier: snapshot.identifier,
        version: snapshot.version,
        activatedAt,
      });
    }
  }

  getSnapshot<T = unknown>(
    identifier: RuntimeCacheIdentifier,
  ): RuntimeRegistrySnapshot<T> | undefined {
    const entry = this.entries.get(identifier);
    if (!entry || entry.status !== 'activated' || entry.data === undefined) {
      return undefined;
    }
    return {
      identifier,
      version: entry.version,
      activatedAt: entry.activatedAt!,
      data: entry.data as T,
    };
  }

  getActiveData<T = unknown>(
    identifier: RuntimeCacheIdentifier,
  ): T | undefined {
    return this.getSnapshot<T>(identifier)?.data;
  }

  requireActiveData<T = unknown>(identifier: RuntimeCacheIdentifier): T {
    const data = this.getActiveData<T>(identifier);
    if (data === undefined) {
      throw new Error(`Runtime cache ${identifier} is not activated`);
    }
    return data;
  }

  getMetadata(): EnfyraMetadata | undefined {
    return this.getActiveData<EnfyraMetadata>(CACHE_IDENTIFIERS.METADATA);
  }

  requireMetadata(): EnfyraMetadata {
    return this.requireActiveData<EnfyraMetadata>(CACHE_IDENTIFIERS.METADATA);
  }

  getTableMetadata(tableName: string): any | null {
    return this.getMetadata()?.tables.get(tableName) ?? null;
  }

  requireTableMetadata(tableName: string): any {
    const table = this.getTableMetadata(tableName);
    if (!table) {
      throw new Error(`Runtime metadata table ${tableName} is not activated`);
    }
    return table;
  }

  getAllTablesMetadata(): any[] {
    return this.getMetadata()?.tablesList ?? [];
  }

  getRoutes(): any[] {
    return (
      this.getActiveData<{ routes: any[] }>(CACHE_IDENTIFIERS.ROUTE)?.routes ??
      []
    );
  }

  requireRoutes(): any[] {
    return this.requireActiveData<{ routes: any[] }>(CACHE_IDENTIFIERS.ROUTE)
      .routes;
  }

  anyEnabledSharedHelperMentionsRawBody(): boolean {
    return this.sharedHelperMentionsRawBody;
  }

  matchRoute(method: string, path: string): RouteMatchResult | null {
    const index = this.routeIndex;
    if (!index) {
      return matchRouteInRoutes(this.requireRoutes(), method, path);
    }
    const normalized = normalizeRoutePath(path);
    const segments = splitRoutePath(normalized);
    const lowerKey =
      segments.length > 0
        ? `/${segments.map((s) => s.toLowerCase()).join('/')}`
        : '/';
    const exactStatic = index.staticRoutes.get(`${method}:${lowerKey}`);
    if (exactStatic && isRouteMethodAvailable(exactStatic, method)) {
      return { route: exactStatic, params: {} };
    }
    const dynamicMatch =
      index.dynamicRoutes.length > 0
        ? matchRouteInRoutes(index.dynamicRoutes, method, path)
        : null;
    if ((method === 'PATCH' || method === 'DELETE') && segments.length >= 1) {
      const parentSegments = segments.slice(0, -1);
      const parentLowerKey =
        parentSegments.length > 0
          ? `/${parentSegments.map((s) => s.toLowerCase()).join('/')}`
          : '/';
      const implicitRoute = index.implicitIdRoutes.get(
        `${method}:${parentLowerKey}`,
      );
      if (implicitRoute && isRouteMethodAvailable(implicitRoute, method)) {
        const lastRaw = segments[segments.length - 1]!;
        let id = lastRaw;
        if (id.includes('%')) {
          try {
            id = decodeURIComponent(id);
          } catch {}
        }
        if (!dynamicMatch) {
          return { route: implicitRoute, params: { id } };
        }
        const routes = this.requireRoutes();
        return matchRouteInRoutes(routes, method, path);
      }
    }
    return dynamicMatch;
  }

  getGuardsForRoute(
    position: GuardPosition,
    routePath: string,
    method: string,
  ): GuardNode[] {
    const cache = this.requireActiveData<GuardCache>(CACHE_IDENTIFIERS.GUARD);
    const globalGuards =
      position === 'pre_auth' ? cache.preAuthGlobal : cache.postAuthGlobal;
    const routeMap =
      position === 'pre_auth' ? cache.preAuthByRoute : cache.postAuthByRoute;
    const routeGuards = routeMap.get(routePath);

    if (
      globalGuards.length === 0 &&
      (!routeGuards || routeGuards.length === 0)
    ) {
      return EMPTY_GUARDS;
    }

    const matched: GuardNode[] = [];
    for (const guard of globalGuards) {
      if (guard.isGlobal && guard.excludeRoutePaths.includes(routePath)) {
        continue;
      }
      if (guard.methods.length === 0 || guard.methods.includes(method)) {
        matched.push(guard);
      }
    }
    if (routeGuards) {
      for (const guard of routeGuards) {
        if (guard.isGlobal && guard.excludeRoutePaths.includes(routePath)) {
          continue;
        }
        if (guard.methods.length === 0 || guard.methods.includes(method)) {
          matched.push(guard);
        }
      }
    }
    return matched.length === 0 ? EMPTY_GUARDS : matched;
  }

  /**
   * GraphQL guard lookup: merge the 4 matrix buckets (exact → byTable →
   * byOperation → global) and sort by priority. GQL has no route/methods, so
   * no method filtering is applied.
   */
  getGuardsForGraphql(
    position: GuardPosition,
    tableName: string,
    operation: GraphqlOperationName,
  ): GuardNode[] {
    const cache = this.requireActiveData<GuardCache>(CACHE_IDENTIFIERS.GUARD);
    const exactKey = `${tableName}:${operation}`;
    const exactMap =
      position === 'pre_auth' ? cache.gqlPreAuthExact : cache.gqlPostAuthExact;
    const byTableMap =
      position === 'pre_auth'
        ? cache.gqlPreAuthByTable
        : cache.gqlPostAuthByTable;
    const byOpMap =
      position === 'pre_auth'
        ? cache.gqlPreAuthByOperation
        : cache.gqlPostAuthByOperation;
    const global =
      position === 'pre_auth'
        ? cache.gqlPreAuthGlobal
        : cache.gqlPostAuthGlobal;

    const all = [
      ...(exactMap.get(exactKey) || []),
      ...(byTableMap.get(tableName) || []),
      ...(byOpMap.get(operation) || []),
      ...global,
    ];
    return all.sort((a, b) => a.priority - b.priority);
  }

  getSettings(): SettingData | undefined {
    return this.getActiveData<SettingData>(CACHE_IDENTIFIERS.SETTING);
  }

  requireSettings(): SettingData {
    return this.requireActiveData<SettingData>(CACHE_IDENTIFIERS.SETTING);
  }

  getMaxQueryDepth(): number {
    return this.getSettings()?.maxQueryDepth ?? DEFAULT_MAX_QUERY_DEPTH;
  }

  getMaxUploadFileSizeBytes(): number {
    return (
      (this.getSettings()?.maxUploadFileSize ??
        DEFAULT_MAX_UPLOAD_FILE_SIZE_MB) *
      1024 *
      1024
    );
  }

  getMaxRequestBodySizeBytes(): number {
    return (
      (this.getSettings()?.maxRequestBodySize ??
        DEFAULT_MAX_REQUEST_BODY_SIZE_MB) *
      1024 *
      1024
    );
  }

  getSetting<T = any>(key: string): T | undefined {
    return this.getSettings()?.[key];
  }

  getStorageConfigById(id: unknown): any | null {
    const cache = this.requireActiveData<Map<string | number, any>>(
      CACHE_IDENTIFIERS.STORAGE,
    );
    if (id === null || id === undefined || id === '') return null;

    const candidates: Array<string | number> = [];
    if (typeof id === 'number' || typeof id === 'string') {
      candidates.push(id);
    }
    if (typeof id === 'number') {
      candidates.push(String(id));
    } else if (typeof id === 'string' && !Number.isNaN(Number(id))) {
      candidates.push(Number(id));
    } else if (
      typeof id === 'object' &&
      id !== null &&
      typeof (id as any).toString === 'function'
    ) {
      candidates.push((id as any).toString());
    }

    for (const candidate of candidates) {
      const config = cache.get(candidate);
      if (config) return config;
    }
    return null;
  }

  getStorageConfigByType(type: string): any | null {
    const cache = this.requireActiveData<Map<string | number, any>>(
      CACHE_IDENTIFIERS.STORAGE,
    );
    for (const config of cache.values()) {
      if (config.type === type && config.isEnabled) return config;
    }
    return null;
  }

  getDefaultStorageConfig(): any | null {
    const cache = this.requireActiveData<Map<string | number, any>>(
      CACHE_IDENTIFIERS.STORAGE,
    );
    const seenIds = new Set<string>();
    for (const config of cache.values()) {
      const id = config?.id ?? config?._id;
      const key = id == null ? JSON.stringify(config) : String(id);
      if (seenIds.has(key)) continue;
      seenIds.add(key);
      if (config.isEnabled && config.isDefault === true) return config;
    }
    return null;
  }

  getOauthConfigByProvider(provider: string): OAuthConfig | null {
    const cache = this.requireActiveData<Map<string, OAuthConfig>>(
      CACHE_IDENTIFIERS.OAUTH_CONFIG,
    );
    return cache.get(provider) || null;
  }

  getOauthProviders(): string[] {
    const cache = this.requireActiveData<Map<string, OAuthConfig>>(
      CACHE_IDENTIFIERS.OAUTH_CONFIG,
    );
    return Array.from(cache.keys());
  }

  getCorsOriginPolicy(): CorsOriginPolicy | undefined {
    return this.getActiveData<CorsOriginPolicy>(CACHE_IDENTIFIERS.CORS_ORIGIN);
  }

  getFlows(): FlowDefinition[] {
    return this.requireActiveData<FlowDefinition[]>(CACHE_IDENTIFIERS.FLOW);
  }

  getFlowById(id: number | string | undefined | null): FlowDefinition | null {
    if (id === undefined || id === null || id === '') return null;
    const idStr = String(id);
    return (
      this.getFlows().find(
        (flow) =>
          flow.id === id || flow.id === Number(id) || String(flow.id) === idStr,
      ) || null
    );
  }

  getFlowByName(name: string | undefined | null): FlowDefinition | null {
    if (!name) return null;
    return this.getFlows().find((flow) => flow.name === name) || null;
  }

  getFlowsByTriggerType(triggerType: string): FlowDefinition[] {
    return this.getFlows().filter((flow) =>
      (flow.triggers || []).some((t) => t.type === triggerType && t.isEnabled),
    );
  }

  getWebsocketGateways(): WebSocketGateway[] {
    return this.requireActiveData<WebSocketGateway[]>(
      CACHE_IDENTIFIERS.WEBSOCKET,
    );
  }

  getWebsocketGatewayByPath(path: string): WebSocketGateway | null {
    return (
      this.getWebsocketGateways().find((gateway) => gateway.path === path) ||
      null
    );
  }

  getWebsocketEventsByGatewayId(gatewayId: number | string): WebSocketEvent[] {
    const gateway = this.getWebsocketGateways().find(
      (candidate) => String(candidate.id) === String(gatewayId),
    );
    return gateway?.events || [];
  }

  getColumnRulesForColumn(columnId: string | number): TColumnRule[] {
    const cache = this.requireActiveData<Map<string, TColumnRule[]>>(
      CACHE_IDENTIFIERS.COLUMN_RULE,
    );
    return cache.get(String(columnId)) ?? [];
  }

  getFieldPermissionPoliciesFor(
    user: any,
    tableName: string,
    action: TFieldPermissionAction,
  ): TCompiledFieldPolicy[] {
    const cache = this.requireActiveData<Map<string, TCompiledFieldPolicy>>(
      CACHE_IDENTIFIERS.FIELD_PERMISSION,
    );
    if (cache.size === 0) return EMPTY_POLICIES;
    const policies: TCompiledFieldPolicy[] = [];

    const userId = this.toIdString(user);
    if (userId) {
      const userPolicy = cache.get(`u:${userId}|${tableName}|${action}`);
      if (userPolicy) policies.push(userPolicy);
    }

    const catchAllPolicy = cache.get(`r:null|${tableName}|${action}`);
    if (catchAllPolicy) policies.push(catchAllPolicy);

    const roles = user?.roles;
    if (Array.isArray(roles) && roles.length > 0) {
      const seenRoles = new Set<string>();
      for (let i = 0; i < roles.length; i += 1) {
        const roleId = this.toIdString(roles[i]);
        if (roleId === null || seenRoles.has(roleId)) continue;
        seenRoles.add(roleId);
        const rolePolicy = cache.get(`r:${roleId}|${tableName}|${action}`);
        if (rolePolicy) policies.push(rolePolicy);
      }
    }

    return policies;
  }

  getSharedHelpers(): SharedHelperDefinition[] {
    return this.requireActiveData<SharedHelperDefinition[]>(
      CACHE_IDENTIFIERS.HELPER,
    );
  }

  getPackages(): string[] {
    return this.requireActiveData<string[]>(CACHE_IDENTIFIERS.PACKAGE);
  }

  upsertInstalledPackage(name: string): void {
    const entry = this.entries.get(CACHE_IDENTIFIERS.PACKAGE);
    if (!entry || entry.status !== 'activated' || !Array.isArray(entry.data)) {
      return;
    }
    const existing = entry.data as string[];
    if (existing.includes(name)) {
      return;
    }
    const nextEntry: RuntimeRegistryEntry = {
      ...entry,
      version: entry.version + 1,
      activatedAt: new Date().toISOString(),
      data: [...existing, name],
    };
    this.entries.set(CACHE_IDENTIFIERS.PACKAGE, nextEntry);
    this.publishStates.set(CACHE_IDENTIFIERS.PACKAGE, nextEntry);
  }

  getGraphqlDefinitions(): Map<string, TGqlDefinition> {
    return this.requireActiveData<Map<string, TGqlDefinition>>(
      CACHE_IDENTIFIERS.GRAPHQL,
    );
  }

  getGraphqlDefinitionForTable(tableName: string): TGqlDefinition | undefined {
    return this.getGraphqlDefinitions().get(tableName);
  }

  isGraphqlEnabledForTable(tableName: string): boolean {
    if (isMetadataTable(tableName)) return false;
    return !!this.getGraphqlDefinitionForTable(tableName)?.isEnabled;
  }

  getAllEnabledGraphqlDefinitions(): TGqlDefinition[] {
    return Array.from(this.getGraphqlDefinitions().values()).filter(
      (definition) =>
        definition.isEnabled && !isMetadataTable(definition.tableName),
    );
  }

  getFolderTreeCache(): FolderTreeCache {
    return this.requireActiveData<FolderTreeCache>(
      CACHE_IDENTIFIERS.FOLDER_TREE,
    );
  }

  private toIdString(value: any): string | null {
    if (value === undefined || value === null) return null;
    return String(value?._id ?? value?.id ?? value);
  }

  getFolderTree(): FolderNode[] {
    return this.getFolderTreeCache().tree;
  }

  getFolders(): Map<string, FolderNode> {
    return this.getFolderTreeCache().folders;
  }

  isCircularFolderParent(
    folderId: string | null,
    newParentId: string | null,
  ): boolean {
    if (!folderId) return false;
    if (!newParentId) return false;

    const cache = this.getFolderTreeCache();
    const visited = new Set<string>();
    let currentId: string | null = newParentId;

    while (currentId) {
      if (currentId === folderId) return true;
      if (visited.has(currentId)) break;

      visited.add(currentId);
      const folder = cache.folders.get(currentId);
      currentId = folder?.parentId ?? null;
    }

    return false;
  }

  lookupTableByName(tableName: string): any | null {
    return this.getTableMetadata(tableName);
  }

  lookupTableById(tableId: number | string): any | null {
    return (
      this.getMetadata()?.tablesList.find((table) => {
        const recordId = table.id ?? table._id;
        return (
          recordId === tableId ||
          String(recordId) === String(tableId) ||
          recordId === Number(tableId)
        );
      }) ?? null
    );
  }

  getEntry(
    identifier: RuntimeCacheIdentifier,
  ): RuntimeRegistryEntry | undefined {
    const entry =
      this.publishStates.get(identifier) ?? this.entries.get(identifier);
    return entry ? { ...entry } : undefined;
  }

  private cloneRuntimeData<T>(data: T): T {
    try {
      return structuredClone(data);
    } catch {
      return this.cloneValue(data, new WeakMap()) as T;
    }
  }

  private cloneValue(value: unknown, seen: WeakMap<object, unknown>): unknown {
    if (value === null || typeof value !== 'object') return value;
    const existing = seen.get(value);
    if (existing) return existing;

    if (value instanceof Date) {
      return new Date(value.getTime());
    }

    if (value instanceof Map) {
      const clone = new Map();
      seen.set(value, clone);
      for (const [key, item] of value.entries()) {
        clone.set(this.cloneValue(key, seen), this.cloneValue(item, seen));
      }
      return clone;
    }

    if (value instanceof Set) {
      const clone = new Set();
      seen.set(value, clone);
      for (const item of value.values()) {
        clone.add(this.cloneValue(item, seen));
      }
      return clone;
    }

    if (Array.isArray(value)) {
      const clone: unknown[] = [];
      seen.set(value, clone);
      for (const item of value) {
        clone.push(this.cloneValue(item, seen));
      }
      return clone;
    }

    const clone: Record<string, unknown> = {};
    seen.set(value, clone);
    for (const [key, item] of Object.entries(value)) {
      clone[key] = this.cloneValue(item, seen);
    }
    return clone;
  }
}
