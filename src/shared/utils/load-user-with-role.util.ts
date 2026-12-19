import { randomUUID } from 'node:crypto';
import type { ObjectId } from 'mongodb';
import type { ICache } from '../../domain/shared/interfaces/cache.interface';
import type { IQueryBuilder } from '../../domain/shared/interfaces/query-builder.interface';
import { DatabaseConfigService } from '../services';
import {
  getMongoObjectIdCtor,
  isMongoObjectId,
} from './mongo-object-id.util';

export const USER_CACHE_TTL_MS = 60_000;
const USER_AUTHORIZATION_REVISION_TTL_MS = 365 * 24 * 60 * 60 * 1_000;
export const MAX_LOCAL_USER_CACHE_ENTRIES = 10_000;

type CachedUserEntry = {
  expiresAt: number;
  revision: string;
  user: any;
};

const localUserCache = new Map<string, CachedUserEntry>();
const inFlightLoads = new Map<string, Promise<any | null>>();
const userInvalidationEpochs = new Map<string, number>();

function bumpInvalidationEpoch(cacheKey: string): void {
  if (userInvalidationEpochs.size >= MAX_LOCAL_USER_CACHE_ENTRIES * 2) {
    const oldest = userInvalidationEpochs.keys().next().value;
    if (oldest !== undefined) userInvalidationEpochs.delete(oldest);
  }
  const next = (userInvalidationEpochs.get(cacheKey) ?? 0) + 1;
  userInvalidationEpochs.delete(cacheKey);
  userInvalidationEpochs.set(cacheKey, next);
}

function freezeUserRoles(user: any): void {
  if (!user || !Array.isArray(user.roles) || Object.isFrozen(user.roles)) {
    return;
  }
  for (let i = 0; i < user.roles.length; i += 1) {
    const role = user.roles[i];
    if (role && typeof role === 'object' && !Object.isFrozen(role)) {
      Object.freeze(role);
    }
  }
  Object.freeze(user.roles);
}

function setLocalUserCache(cacheKey: string, entry: CachedUserEntry): void {
  freezeUserRoles(entry.user);
  localUserCache.delete(cacheKey);
  if (localUserCache.size >= MAX_LOCAL_USER_CACHE_ENTRIES) {
    const now = Date.now();
    for (const [key, candidate] of localUserCache.entries()) {
      if (candidate.expiresAt <= now) {
        localUserCache.delete(key);
      }
    }
    while (localUserCache.size >= MAX_LOCAL_USER_CACHE_ENTRIES) {
      const oldestKey = localUserCache.keys().next().value;
      if (oldestKey === undefined) break;
      localUserCache.delete(oldestKey);
    }
  }
  localUserCache.set(cacheKey, entry);
}

export function userCacheKey(id: unknown): string {
  return `user:${String(id)}`;
}

export function userAuthorizationRevisionKey(id: unknown): string {
  return `auth:user:${String(id)}:revision`;
}

function normalizeUserLookupId(
  queryBuilder: IQueryBuilder,
  rawId: unknown,
): unknown | null {
  if (rawId === undefined || rawId === null) return null;
  return queryBuilder.isMongoDb() ? toMongoObjectId(rawId) : toSqlId(rawId);
}

function toMongoObjectId(value: unknown): ObjectId | null {
  if (isMongoObjectId(value)) return value;
  if (typeof value === 'string' && /^[0-9a-fA-F]{24}$/.test(value)) {
    const ObjectIdCtor = getMongoObjectIdCtor();
    return new ObjectIdCtor(value);
  }
  return null;
}

function toSqlId(value: unknown): unknown | null {
  if (typeof value === 'number') {
    return Number.isSafeInteger(value) ? value : null;
  }
  if (typeof value !== 'string') return null;
  if (/^[0-9]+$/.test(value)) return value;
  if (
    /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(
      value,
    )
  ) {
    return value;
  }
  return null;
}

function normalizeRoleLookupId(
  queryBuilder: IQueryBuilder,
  rawRole: unknown,
): unknown | null {
  const roleId =
    rawRole && typeof rawRole === 'object' && !isMongoObjectId(rawRole)
      ? ((rawRole as { _id?: unknown; id?: unknown })._id ??
        (rawRole as { id?: unknown }).id)
      : rawRole;
  if (roleId === undefined || roleId === null) return null;
  return queryBuilder.isMongoDb() ? toMongoObjectId(roleId) : toSqlId(roleId);
}

function isHydratedRoleRecord(
  rawRole: unknown,
): rawRole is Record<string, unknown> {
  if (
    !rawRole ||
    typeof rawRole !== 'object' ||
    Array.isArray(rawRole) ||
    rawRole instanceof Date ||
    Buffer.isBuffer(rawRole) ||
    typeof (rawRole as { toHexString?: unknown }).toHexString === 'function'
  ) {
    return false;
  }
  const proto = Object.getPrototypeOf(rawRole);
  if (proto !== Object.prototype && proto !== null) {
    return false;
  }
  return (
    Object.prototype.hasOwnProperty.call(rawRole, 'name') &&
    (rawRole as Record<string, unknown>).name != null
  );
}

export async function loadUserWithRoles(
  queryBuilder: IQueryBuilder,
  rawId: unknown,
): Promise<any | null> {
  const idField = DatabaseConfigService.getPkField();
  const idValue = normalizeUserLookupId(queryBuilder, rawId);
  if (!idValue) return null;

  const user = await queryBuilder.findOne({
    table: 'enfyra_user',
    where: { [idField]: idValue },
    fields: ['*', 'roles.*'],
    deep: { roles: { limit: -1 } },
  });
  if (!user) return null;

  const orderedKeys: string[] = [];
  const hydratedByKey = new Map<string, unknown>();
  const missingByKey = new Map<string, unknown>();

  for (const rawRole of Array.isArray(user.roles) ? user.roles : []) {
    const roleId = normalizeRoleLookupId(queryBuilder, rawRole);
    if (roleId === null) continue;
    const key = String(roleId);
    const alreadySeen = hydratedByKey.has(key) || missingByKey.has(key);
    if (!alreadySeen) {
      orderedKeys.push(key);
    }
    if (isHydratedRoleRecord(rawRole)) {
      hydratedByKey.set(key, rawRole);
      missingByKey.delete(key);
    } else if (!hydratedByKey.has(key) && !missingByKey.has(key)) {
      missingByKey.set(key, roleId);
    }
  }

  if (orderedKeys.length === 0) {
    user.roles = [];
    return user;
  }

  if (missingByKey.size === 0) {
    user.roles = orderedKeys
      .map((key) => hydratedByKey.get(key))
      .filter(Boolean);
    return user;
  }

  const missingIds = Array.from(missingByKey.values());
  const fetchedRoles =
    missingIds.length > 1 && typeof queryBuilder.find === 'function'
      ? (
          await queryBuilder.find({
            table: 'enfyra_role',
            filter: { [idField]: { _in: missingIds } },
            limit: -1,
          })
        )?.data ?? []
      : await Promise.all(
          missingIds.map((roleId) =>
            queryBuilder.findOne({
              table: 'enfyra_role',
              where: { [idField]: roleId },
            }),
          ),
        );

  const fetchedByKey = new Map<string, unknown>();
  for (const role of fetchedRoles) {
    if (!role) continue;
    const roleId = normalizeRoleLookupId(queryBuilder, role);
    if (roleId !== null) {
      fetchedByKey.set(String(roleId), role);
    }
  }

  user.roles = orderedKeys
    .map((key) => hydratedByKey.get(key) ?? fetchedByKey.get(key))
    .filter(Boolean);
  return user;
}

export async function loadCachedUserWithRoles(
  queryBuilder: IQueryBuilder,
  cacheService: ICache | undefined,
  rawId: unknown,
): Promise<any | null> {
  const idValue = normalizeUserLookupId(queryBuilder, rawId);
  if (!idValue) return null;

  const revision = await getOrCreateUserAuthorizationRevision(
    cacheService,
    idValue,
  );
  if (!revision) return loadUserWithRoles(queryBuilder, idValue);

  const cacheKey = userCacheKey(idValue);
  const cachedUser = localUserCache.get(cacheKey);
  if (cachedUser) {
    if (cachedUser.revision === revision && cachedUser.expiresAt > Date.now()) {
      localUserCache.delete(cacheKey);
      localUserCache.set(cacheKey, cachedUser);
      return cachedUser.user;
    }
    localUserCache.delete(cacheKey);
  }

  const flightKey = `${cacheKey}:${revision}`;
  const pending = inFlightLoads.get(flightKey);
  if (pending) {
    return pending;
  }

  const startEpoch = userInvalidationEpochs.get(cacheKey) ?? 0;
  const loadPromise = loadUserWithRoles(queryBuilder, idValue)
    .then((user) => {
      if (user && (userInvalidationEpochs.get(cacheKey) ?? 0) === startEpoch) {
        setLocalUserCache(cacheKey, {
          user,
          revision,
          expiresAt: Date.now() + USER_CACHE_TTL_MS,
        });
      }
      return user;
    })
    .finally(() => {
      if (inFlightLoads.get(flightKey) === loadPromise) {
        inFlightLoads.delete(flightKey);
      }
    });
  inFlightLoads.set(flightKey, loadPromise);
  return loadPromise;
}

export async function primeCachedUserWithRoles(
  queryBuilder: IQueryBuilder,
  cacheService: ICache | undefined,
  rawId: unknown,
): Promise<void> {
  const idValue = normalizeUserLookupId(queryBuilder, rawId);
  if (!idValue) return;
  const revision = await getOrCreateUserAuthorizationRevision(
    cacheService,
    idValue,
  );
  if (!revision) return;

  const user = await loadUserWithRoles(queryBuilder, idValue);
  if (!user) return;
  setLocalUserCache(userCacheKey(idValue), {
    user,
    revision,
    expiresAt: Date.now() + USER_CACHE_TTL_MS,
  });
}

export function primeCachedUserSnapshot(
  rawId: unknown,
  user: any,
  revision = 'test',
): void {
  if (!user || rawId === undefined || rawId === null) return;
  setLocalUserCache(userCacheKey(rawId), {
    user,
    revision,
    expiresAt: Date.now() + USER_CACHE_TTL_MS,
  });
}

export async function bumpUserAuthorizationRevision(
  cacheService: ICache,
  rawId: unknown,
): Promise<void> {
  if (rawId === undefined || rawId === null) return;
  await cacheService.set(
    userAuthorizationRevisionKey(rawId),
    randomUUID(),
    USER_AUTHORIZATION_REVISION_TTL_MS,
  );
}

export function invalidateCachedUserWithRoles(rawId: unknown): void {
  if (rawId === undefined || rawId === null) return;
  const cacheKey = userCacheKey(rawId);
  localUserCache.delete(cacheKey);
  bumpInvalidationEpoch(cacheKey);
  for (const flightKey of inFlightLoads.keys()) {
    if (flightKey === cacheKey || flightKey.startsWith(`${cacheKey}:`)) {
      inFlightLoads.delete(flightKey);
    }
  }
}

export function clearLocalUserCacheForTesting(): void {
  localUserCache.clear();
  inFlightLoads.clear();
  userInvalidationEpochs.clear();
}

async function getOrCreateUserAuthorizationRevision(
  cacheService: ICache | undefined,
  rawId: unknown,
): Promise<string | null> {
  if (!cacheService) return null;
  try {
    const key = userAuthorizationRevisionKey(rawId);
    const current = await cacheService.get<string>(key);
    if (typeof current === 'string' && current) return current;

    const revision = randomUUID();
    await cacheService.set(key, revision, USER_AUTHORIZATION_REVISION_TTL_MS);
    return revision;
  } catch {
    return null;
  }
}

const EMPTY_ROLES: readonly unknown[] = Object.freeze([]);

export function withUserRequestContext(
  user: any,
  context: {
    loginProvider?: unknown;
    tokenType?: unknown;
    tokenId?: unknown;
  },
): any {
  if (!user) return user;
  const roles = Array.isArray(user.roles) ? user.roles : EMPTY_ROLES;
  return {
    ...user,
    roles,
    loginProvider: context.loginProvider ?? null,
    tokenType: context.tokenType ?? null,
    apiTokenId: context.tokenId ?? null,
  };
}
