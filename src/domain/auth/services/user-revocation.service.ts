import type { IRedisPubSub } from '../../shared/interfaces/redis-pubsub.interface';
import { getMongoObjectIdCtor } from '../../../shared/utils/mongo-object-id.util';
import type { ICache } from '../../shared/interfaces/cache.interface';
import type { IQueryBuilder } from '../../shared/interfaces/query-builder.interface';
import { Logger } from '../../../shared/logger';
import {
  bumpUserAuthorizationRevision,
  invalidateCachedUserWithRoles,
} from '../../../shared/utils/load-user-with-role.util';
import type { UserRevocationOptions } from '../types/user-revocation.types';

const USER_REVOKED_CHANNEL = 'user:revoked';
const MONGO_OBJECT_ID_HEX_RE = /^[a-fA-F0-9]{24}$/;

function normalizeExcludeSessionId(value: unknown): string | undefined {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed.length > 0 ? trimmed : undefined;
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return String(value);
  }
  return undefined;
}

export class UserRevocationService {
  private readonly logger = new Logger(UserRevocationService.name);
  private readonly redisPubSubService: IRedisPubSub;
  private readonly cacheService: ICache;
  private readonly queryBuilderService: IQueryBuilder;

  constructor(deps: {
    redisPubSubService: IRedisPubSub;
    cacheService: ICache;
    queryBuilderService: IQueryBuilder;
  }) {
    this.redisPubSubService = deps.redisPubSubService;
    this.cacheService = deps.cacheService;
    this.queryBuilderService = deps.queryBuilderService;
  }

  async init(): Promise<void> {
    this.redisPubSubService.subscribeWithHandler(
      USER_REVOKED_CHANNEL,
      (_channel, message) => {
        try {
          const payload = JSON.parse(message);
          if (payload?.userId !== undefined) {
            const excludeSessionId =
              typeof payload.excludeSessionId === 'string'
                ? normalizeExcludeSessionId(payload.excludeSessionId)
                : undefined;
            this.handleRevocation(payload.userId, excludeSessionId).catch(
              (err) => {
                this.logger.error('Revocation handler failed', err);
              },
            );
          }
        } catch (err) {
          this.logger.error('Invalid revocation message', err as Error);
        }
      },
    );
  }

  async publish(
    userId: unknown,
    options?: UserRevocationOptions,
  ): Promise<void> {
    if (userId === undefined || userId === null) return;
    const excludeSessionId = normalizeExcludeSessionId(
      options?.excludeSessionId,
    );
    await bumpUserAuthorizationRevision(this.cacheService, userId);
    await this.redisPubSubService.publish(USER_REVOKED_CHANNEL, {
      userId: String(userId),
      ...(excludeSessionId ? { excludeSessionId } : {}),
    });
  }

  private async handleRevocation(
    userId: unknown,
    excludeSessionId?: string,
  ): Promise<void> {
    invalidateCachedUserWithRoles(userId);

    const cleanExcludeSessionId =
      typeof excludeSessionId === 'string'
        ? normalizeExcludeSessionId(excludeSessionId)
        : undefined;
    const isMongoDB = this.queryBuilderService.isMongoDb();
    if (isMongoDB) {
      const ObjectIdCtor = getMongoObjectIdCtor();
      const idValue =
        typeof userId === 'string' && ObjectIdCtor.isValid(userId)
          ? new ObjectIdCtor(userId)
          : userId;
      const where: Array<{
        field: string;
        operator: '=' | '!=';
        value: unknown;
      }> = [{ field: 'user', operator: '=', value: idValue }];
      if (cleanExcludeSessionId) {
        const excludeIdValue =
          MONGO_OBJECT_ID_HEX_RE.test(cleanExcludeSessionId) &&
          ObjectIdCtor.isValid(cleanExcludeSessionId)
            ? new ObjectIdCtor(cleanExcludeSessionId)
            : cleanExcludeSessionId;
        where.push({ field: '_id', operator: '!=', value: excludeIdValue });
      }
      await this.queryBuilderService.delete('enfyra_session', { where });
    } else {
      const where: Array<{
        field: string;
        operator: '=' | '!=';
        value: unknown;
      }> = [{ field: 'userId', operator: '=', value: String(userId) }];
      if (cleanExcludeSessionId) {
        where.push({ field: 'id', operator: '!=', value: cleanExcludeSessionId });
      }
      await this.queryBuilderService.delete('enfyra_session', { where });
    }
  }
}
