import { randomUUID } from 'node:crypto';
import type { Redis } from 'ioredis';
import { EnvService } from '../../../shared/services';
import { RedisCacheService } from '../../../engines/cache';
import { evalRedisScript } from '../../../engines/cache/utils/redis-eval-script.util';
import { AuthorizationException } from '../../../domain/exceptions';
import type { RuntimeNamespaceLifecycleService } from '../../../engines/cache/services/runtime-namespace-lifecycle.service';
import {
  MONGO_MIGRATION_SAGA_RECOVERY_LOCK_KEY,
  PROVISION_LOCK_KEY,
  SAGA_ORPHAN_RECOVERY_LOCK_KEY,
  SYSTEM_QUEUES,
} from '../../../shared/utils/constant';
import type {
  RedisAdminKeyDetail,
  RedisAdminKeySummary,
  RedisAdminNamespaceScope,
  RedisAdminOverview,
  RedisAdminSeverity,
  RedisAdminSystemKind,
  RedisAdminSystemMark,
  RedisAdminValueType,
} from '../types';

const DEFAULT_SCAN_COUNT = 10;
const MAX_SCAN_COUNT = 500;
const DEFAULT_VALUE_LIMIT = 100;
const MAX_VALUE_LIMIT = 500;
const OVERVIEW_SCAN_COUNT = 500;
const OVERVIEW_SCAN_LIMIT = 10000;
const DESCRIBE_KEYS_BATCH_SIZE = 100;
const MEMORY_USAGE_SAMPLES = 5;
const REDIS_MEMORY_WARNING_RATIO = 0.8;
const REDIS_MEMORY_ERROR_RATIO = 0.95;
const REDIS_FRAGMENTATION_WARNING_RATIO = 2;
const REDIS_FRAGMENTATION_WARNING_MIN_USED_BYTES = 64 * 1024 * 1024;

const DESCRIBE_KEYS_SCRIPT = `
local samples = tonumber(ARGV[1]) or 5
local out = {}
for i = 1, #KEYS do
  local k = KEYS[i]
  local rawType = redis.call('TYPE', k)
  local t = type(rawType) == 'table' and rawType.ok or tostring(rawType)
  local ttl = redis.call('TTL', k)
  local pttl = redis.call('PTTL', k)
  local size = false
  if t == 'string' then
    size = redis.call('STRLEN', k)
  elseif t == 'hash' then
    size = redis.call('HLEN', k)
  elseif t == 'list' then
    size = redis.call('LLEN', k)
  elseif t == 'set' then
    size = redis.call('SCARD', k)
  elseif t == 'zset' then
    size = redis.call('ZCARD', k)
  elseif t == 'stream' then
    size = redis.call('XLEN', k)
  end
  local ok, mem = pcall(redis.call, 'MEMORY', 'USAGE', k, 'SAMPLES', samples)
  if not ok or not mem then
    mem = false
  end
  out[i] = { t, ttl, pttl, size, mem }
end
return out
`;

const MAX_KEY_PAGE_SESSIONS = 100;
const MAX_SCAN_ITERATIONS_PER_PAGE = 50;
const MAX_PAGES_PER_SESSION = 50;

type RedisServerHealth = {
  usedMemoryBytes?: number;
  maxMemoryBytes?: number;
  memFragmentationRatio?: number;
};

type RedisKeyPageSession = {
  pattern: string;
  filter: string;
  count: number;
  pages: RedisAdminKeySummary[][];
  cursors: string[];
  buffer: RedisAdminKeySummary[];
  scanExhausted: boolean;
  complete: boolean;
  updatedAt: number;
};

export class RedisAdminService {
  private readonly redis: Redis;
  private readonly keyPageSessions = new Map<string, RedisKeyPageSession>();
  private readonly nodeName: string;
  private readonly userCacheLimitBytes: number;
  private readonly userCacheMaxValueBytes: number;
  private readonly userCacheService: RedisCacheService;
  private readonly runtimeNamespaceLifecycleService: RuntimeNamespaceLifecycleService | undefined;
  private cachedOverview: { value: RedisAdminOverview; expiresAt: number } | null = null;
  private overviewInFlight: Promise<RedisAdminOverview> | null = null;

  constructor(deps: {
    redis: Redis;
    envService: EnvService;
    userCacheService: RedisCacheService;
    runtimeNamespaceLifecycleService?: RuntimeNamespaceLifecycleService;
  }) {
    this.redis = deps.redis;
    this.userCacheService = deps.userCacheService;
    this.runtimeNamespaceLifecycleService =
      deps.runtimeNamespaceLifecycleService;
    this.nodeName = deps.envService.get('NODE_NAME') || 'enfyra';
    const quota = deps.userCacheService.getQuota();
    this.userCacheLimitBytes = quota?.limitBytes ?? 0;
    this.userCacheMaxValueBytes = quota?.maxValueBytes ?? 0;
  }

  async getOverview(): Promise<RedisAdminOverview> {
    if (this.cachedOverview && Date.now() < this.cachedOverview.expiresAt) {
      return this.cachedOverview.value;
    }
    if (this.overviewInFlight) {
      return this.overviewInFlight;
    }
    this.overviewInFlight = this.computeOverview()
      .then((value) => {
        this.cachedOverview = { value, expiresAt: Date.now() + 2_000 };
        return value;
      })
      .finally(() => {
        this.overviewInFlight = null;
      });
    return this.overviewInFlight;
  }

  private async computeOverview(): Promise<RedisAdminOverview> {
    const [info, keys] = await Promise.all([
      this.readInfo('memory'),
      this.scanForOverview(),
    ]);
    const groups = new Map<
      string,
      {
        name: string;
        count: number;
        memoryBytes: number;
        system: boolean;
        systemKind?: NonNullable<RedisAdminSystemMark['systemKind']>;
        namespace?: string;
        scope: RedisAdminNamespaceScope;
      }
    >();
    const allSummaries = await this.describeKeysBatch(
      keys.keys.filter((key) => this.isReadableKey(key)),
    );
    const summaries = allSummaries;
    const currentSummaries = summaries.filter(
      (summary) => summary.namespaceScope === 'current',
    );
    const browserSummaries = currentSummaries.filter(
      (summary) => !this.isTransientKey(summary),
    );

    for (const summary of currentSummaries) {
      const group = this.groupKey(summary);
      const current: RedisAdminOverview['groups'][number] = groups.get(group.name) ?? {
        ...group,
        count: 0,
        memoryBytes: 0,
        system: summary.isSystem,
        ...(summary.systemKind !== undefined ? { systemKind: summary.systemKind } : {}),
      };
      current.count += 1;
      current.memoryBytes += summary.memoryBytes ?? 0;
      current.system = current.system || summary.isSystem;
      if (current.systemKind === undefined && summary.systemKind !== undefined) {
        current.systemKind = summary.systemKind;
      }
      groups.set(group.name, current);
    }

    const server = this.parseServerInfo(info);
    return {
      connected: true,
      health: this.evaluateHealth(server),
      keyCount: browserSummaries.length,
      scanned: keys.scanned,
      scanComplete: keys.complete,
      userCache: await this.getUserCacheQuota(),
      groups: [...groups.values()].sort(
        (a, b) => b.count - a.count || a.name.localeCompare(b.name),
      ),
      topKeys: browserSummaries
        .filter((item) => item.memoryBytes != null)
        .sort((a, b) => (b.memoryBytes ?? 0) - (a.memoryBytes ?? 0))
        .slice(0, 20),
    };
  }

  async listKeys(options: {
    sessionId?: string;
    page?: number;
    cursor?: string;
    pattern?: string;
    count?: number;
    filter?: RedisAdminSystemKind | 'custom' | 'all';
  }): Promise<{
    sessionId: string;
    page: number;
    hasNextPage: boolean;
    cursor: string;
    count: number;
    keys: RedisAdminKeySummary[];
  }> {
    const count = this.clampCount(
      options.count,
      DEFAULT_SCAN_COUNT,
      MAX_SCAN_COUNT,
    );
    const pattern = this.effectiveListPattern(options.pattern) || '*';
    const filter = this.normalizeListFilter(options.filter) || 'all';
    const sessionId = String(options.sessionId || '').trim() || randomUUID();
    const requestedPage = Math.min(
      MAX_PAGES_PER_SESSION,
      Math.max(1, Number(options.page) || 1),
    );
    const session = this.keyPageSession(sessionId, pattern, filter, count);
    while (!session.complete && session.pages.length < requestedPage) {
      await this.appendKeyPage(session, count, pattern, filter);
    }
    const page = Math.min(requestedPage, Math.max(1, session.pages.length));
    const keys = session.pages[page - 1] ?? [];
    return {
      sessionId,
      page,
      hasNextPage: page < session.pages.length || !session.complete,
      cursor: session.cursors[page] ?? '0',
      count: keys.length,
      keys,
    };
  }

  private keyPageSession(sessionId: string, pattern: string, filter: string, count: number) {
    const now = Date.now();
    for (const [id, session] of this.keyPageSessions) {
      if (now - session.updatedAt > 10 * 60 * 1000) this.keyPageSessions.delete(id);
    }
    const current = this.keyPageSessions.get(sessionId);
    if (current && current.pattern === pattern && current.filter === filter && current.count === count) {
      current.updatedAt = now;
      this.keyPageSessions.delete(sessionId);
      this.keyPageSessions.set(sessionId, current);
      return current;
    }
    while (this.keyPageSessions.size >= MAX_KEY_PAGE_SESSIONS) {
      const oldest = this.keyPageSessions.keys().next().value;
      if (oldest === undefined) break;
      this.keyPageSessions.delete(oldest);
    }
    const created: RedisKeyPageSession = {
      pattern,
      filter,
      count,
      pages: [],
      cursors: ['0'],
      buffer: [],
      scanExhausted: false,
      complete: false,
      updatedAt: now,
    };
    this.keyPageSessions.set(sessionId, created);
    return created;
  }

  private async appendKeyPage(session: RedisKeyPageSession, count: number, pattern: string, filter: string) {
    if (session.complete) return;
    let cursor = session.cursors[session.cursors.length - 1] || '0';
    let scanExhausted = session.scanExhausted;
    const readable: RedisAdminKeySummary[] = session.buffer.splice(
      0,
      session.buffer.length,
    );
    let iterations = 0;
    while (
      !scanExhausted &&
      readable.length < count &&
      iterations < MAX_SCAN_ITERATIONS_PER_PAGE
    ) {
      iterations += 1;
      const [nextCursor, keys] = await this.redis.scan(cursor, 'MATCH', pattern, 'COUNT', count);
      cursor = nextCursor;
      if (cursor === '0') scanExhausted = true;
      const summaries = await this.describeKeysBatch(keys);
      readable.push(...summaries.filter((key) => key.namespaceScope === 'current' && this.matchesListFilter(key, filter as any)));
    }
    session.pages.push(readable.slice(0, count));
    session.buffer = readable.slice(count);
    session.cursors.push(cursor);
    session.scanExhausted = scanExhausted;
    session.complete = scanExhausted && session.buffer.length === 0;
    session.updatedAt = Date.now();
  }

  async getKey(
    key: string,
    options?: { limit?: number; includeValue?: boolean },
  ): Promise<RedisAdminKeyDetail> {
    const redisKey = await this.resolveKeyForOperation(key);
    this.assertValidKey(redisKey);
    const summary = await this.describeKey(redisKey);
    const limit = this.clampCount(
      options?.limit,
      DEFAULT_VALUE_LIMIT,
      MAX_VALUE_LIMIT,
    );
    const [value, encoding] = await Promise.all([
      options?.includeValue === false
        ? Promise.resolve({ value: null, truncated: false })
        : this.readKeyValue(redisKey, summary.type, limit),
      this.objectEncoding(redisKey),
    ]);

    return {
      ...summary,
      encoding,
      value: value.value,
      truncated: value.truncated,
    };
  }

  async setKey(input: {
    key: string;
    type?: RedisAdminValueType;
    value: any;
    ttlSeconds?: number | null;
  }): Promise<RedisAdminKeyDetail> {
    const redisKey = await this.resolveKeyForOperation(input.key);
    this.assertCanModify(redisKey);
    const type = input.type || 'string';
    const ttlMs =
      input.ttlSeconds == null ? 0 : Number(input.ttlSeconds) * 1000;
    if (input.ttlSeconds != null) {
      this.assertPositiveTtlSeconds(input.ttlSeconds);
    }
    if (this.isUserCacheDataKey(redisKey)) {
      if (type !== 'string') {
        throw new Error('Redis Admin $cache keys support string values only');
      }
      await this.userCacheService.set(
        this.publicKey(redisKey),
        input.value,
        ttlMs,
      );
    } else {
      await this.writeRawKey(
        redisKey,
        type,
        input.value,
        input.ttlSeconds ?? null,
      );
    }
    return this.getKey(input.key);
  }

  async deleteKey(key: string): Promise<{ deleted: number }> {
    const redisKey = await this.resolveKeyForOperation(key);
    this.assertCanModify(redisKey);
    const existed = await this.redis.exists(redisKey);
    if (this.isUserCacheDataKey(redisKey)) {
      await this.userCacheService.deleteKey(this.publicKey(redisKey));
    } else {
      await this.redis.del(redisKey);
    }
    return { deleted: existed ? 1 : 0 };
  }

  async expireKey(
    key: string,
    ttlSeconds: number | null,
  ): Promise<RedisAdminKeySummary> {
    const redisKey = await this.resolveKeyForOperation(key);
    this.assertCanModify(redisKey);
    if (ttlSeconds == null) {
      await this.redis.expire(redisKey, this.lifecycleTtlSeconds());
    } else {
      this.assertPositiveTtlSeconds(ttlSeconds);
      await this.redis.expire(redisKey, Number(ttlSeconds));
    }
    return this.describeKey(redisKey);
  }

  markSystemKey(key: string): RedisAdminSystemMark {
    const systemPrefixes = [
      {
        prefix: `${this.nodeName}:runtime_cache:`,
        reason: 'runtime cache snapshot',
        systemKind: 'runtime_cache' as const,
      },
      {
        prefix: `${this.nodeName}:socket.io:`,
        reason: 'Socket.IO Redis adapter',
        systemKind: 'socket_io' as const,
      },
      {
        prefix: `${this.nodeName}:runtime-monitor:`,
        reason: 'runtime monitor telemetry',
        systemKind: 'runtime_monitor' as const,
      },
      {
        prefix: `${this.nodeName}:cluster-telemetry:`,
        reason: 'runtime monitor telemetry',
        systemKind: 'runtime_monitor' as const,
      },
    ];
    if (key.startsWith(`${this.nodeName}:user_cache_lock:`)) {
      return {
        isSystem: true,
        modifiable: false,
        systemKind: 'user_cache_lock',
        reason: '$cache distributed lock',
      };
    }
    if (key.startsWith(`${this.nodeName}:user_cache_meta:`)) {
      return {
        isSystem: false,
        modifiable: true,
        systemKind: 'user_cache',
        reason: '$cache quota tracker',
      };
    }
    if (
      key.startsWith(`${this.nodeName}:runtime_lifecycle:`) ||
      key === `${this.nodeName}:runtime_log_retention:lock`
    ) {
      return {
        isSystem: true,
        modifiable: false,
        systemKind: 'runtime_cache',
        reason: 'runtime lifecycle and log retention coordination',
      };
    }
    if (key.startsWith(`${this.nodeName}:user_cache:`)) {
      return {
        isSystem: false,
        modifiable: true,
        systemKind: 'user_cache',
        reason: '$cache user data',
      };
    }
    if (
      key.startsWith(`${this.nodeName}:coord:sql:pool:`) ||
      key.startsWith('coord:sql:pool:')
    ) {
      return {
        isSystem: true,
        modifiable: false,
        systemKind: 'sql_pool_coordination',
        reason: 'SQL pool coordination',
      };
    }
    if (key.startsWith(`${this.nodeName}:rl:`) || key.startsWith('rl:')) {
      return {
        isSystem: true,
        modifiable: false,
        systemKind: 'rate_limit',
        reason: 'rate limit state',
      };
    }
    for (const item of systemPrefixes) {
      if (key.startsWith(item.prefix)) {
        return {
          isSystem: true,
          modifiable: false,
          systemKind: item.systemKind,
          reason: item.reason,
        };
      }
    }
    const queue = this.parseSystemQueueKey(key);
    if (queue) {
      return {
        isSystem: true,
        modifiable: false,
        systemKind: 'bullmq',
        reason: `BullMQ system queue ${queue.queueName}`,
      };
    }
    if (this.isSystemLockKey(key)) {
      return {
        isSystem: true,
        modifiable: false,
        systemKind: 'system_lock',
        reason: 'system lock',
      };
    }
    return { isSystem: false, modifiable: true };
  }

  private buildKeySummary(
    key: string,
    type: RedisAdminValueType,
    ttlSeconds: number,
    ttlMilliseconds: number,
    size: number | undefined,
    memoryBytes: number | null,
  ): RedisAdminKeySummary {
    return {
      key: this.publicKey(key),
      ...this.namespaceForKey(key),
      type,
      ttlSeconds,
      ttlMilliseconds,
      ...(size !== undefined ? { size } : {}),
      memoryBytes,
      ...this.markSystemKey(key),
    };
  }

  private async describeKey(key: string): Promise<RedisAdminKeySummary> {
    const [type, ttlSeconds, ttlMilliseconds, memoryBytes] = await Promise.all([
      this.redis.type(key) as Promise<RedisAdminValueType>,
      this.redis.ttl(key),
      this.redis.pttl(key),
      this.memoryUsage(key),
    ]);
    const size = await this.readSize(key, type);
    return this.buildKeySummary(
      key,
      type,
      ttlSeconds,
      ttlMilliseconds,
      size,
      memoryBytes,
    );
  }

  private async describeKeysBatch(
    keys: string[],
  ): Promise<RedisAdminKeySummary[]> {
    if (keys.length === 0) return [];
    const results: RedisAdminKeySummary[] = [];
    for (let i = 0; i < keys.length; i += DESCRIBE_KEYS_BATCH_SIZE) {
      const chunk = keys.slice(i, i + DESCRIBE_KEYS_BATCH_SIZE);
      const raw = await evalRedisScript(
        this.redis,
        DESCRIBE_KEYS_SCRIPT,
        chunk.length,
        ...chunk,
        MEMORY_USAGE_SAMPLES,
      );
      const entries = Array.isArray(raw) ? raw : [];
      for (let idx = 0; idx < chunk.length; idx++) {
        const key = chunk[idx]!;
        const tuple = entries[idx];
        if (!Array.isArray(tuple)) {
          results.push(await this.describeKey(key));
          continue;
        }
        const [rawType, rawTtl, rawPttl, rawSize, rawMem] = tuple;
        const type = (
          typeof rawType === 'string' && rawType ? rawType : 'none'
        ) as RedisAdminValueType;
        const ttlSeconds = Number(rawTtl ?? -2);
        const ttlMilliseconds = Number(rawPttl ?? -2);
        const size =
          rawSize === null || rawSize === undefined || rawSize === false
            ? undefined
            : Number(rawSize);
        const parsedMem =
          rawMem === null || rawMem === undefined || rawMem === false
            ? null
            : Number(rawMem);
        const memoryBytes =
          parsedMem !== null && Number.isFinite(parsedMem) ? parsedMem : null;
        results.push(
          this.buildKeySummary(
            key,
            type,
            Number.isFinite(ttlSeconds) ? ttlSeconds : -2,
            Number.isFinite(ttlMilliseconds) ? ttlMilliseconds : -2,
            size !== undefined && Number.isFinite(size) ? size : undefined,
            memoryBytes,
          ),
        );
      }
    }
    return results;
  }

  private async readKeyValue(
    key: string,
    type: RedisAdminValueType,
    limit: number,
  ): Promise<{ value: any; truncated: boolean }> {
    switch (type) {
      case 'string': {
        const value = await this.readStringValue(key);
        return { value, truncated: false };
      }
      case 'hash': {
        const rows = await this.scanHash(key, limit);
        return rows;
      }
      case 'list': {
        const [items, size] = await Promise.all([
          this.redis.lrange(key, 0, limit - 1),
          this.redis.llen(key),
        ]);
        return { value: items, truncated: size > items.length };
      }
      case 'set':
        return this.scanSet(key, limit);
      case 'zset': {
        const [items, size] = await Promise.all([
          this.redis.zrange(key, 0, limit - 1, 'WITHSCORES'),
          this.redis.zcard(key),
        ]);
        const value = [];
        for (let i = 0; i < items.length; i += 2) {
          value.push({ value: items[i], score: Number(items[i + 1]) });
        }
        return { value, truncated: size > value.length };
      }
      case 'stream': {
        const items = await this.redis.xrange(key, '-', '+', 'COUNT', limit);
        const size = await this.redis.xlen(key);
        return {
          value: items.map(([id, fields]) => ({ id, fields })),
          truncated: size > items.length,
        };
      }
      case 'none':
        return { value: null, truncated: false };
      default:
        return { value: null, truncated: false };
    }
  }

  private async writeRawKey(
    key: string,
    type: RedisAdminValueType,
    value: any,
    ttlSeconds: number | null,
  ): Promise<void> {
    const pipeline = this.redisTransaction();
    pipeline.del(key);
    switch (type) {
      case 'string':
        pipeline.set(key, this.toRedisString(value));
        break;
      case 'hash': {
        const entries = this.asRecord(value);
        for (const [field, item] of Object.entries(entries)) {
          pipeline.hset(key, field, this.toRedisString(item));
        }
        break;
      }
      case 'list':
        for (const item of this.asArray(value)) {
          pipeline.rpush(key, this.toRedisString(item));
        }
        break;
      case 'set':
        for (const item of this.asArray(value)) {
          pipeline.sadd(key, this.toRedisString(item));
        }
        break;
      case 'zset':
        for (const item of this.asZSet(value)) {
          pipeline.zadd(key, item.score, this.toRedisString(item.value));
        }
        break;
      default:
        throw new Error(`Redis Admin cannot write ${type} values`);
    }
    pipeline.expire(key, ttlSeconds ?? this.lifecycleTtlSeconds());
    await pipeline.exec();
  }

  private toRedisString(value: any): string {
    return typeof value === 'string' ? value : JSON.stringify(value);
  }

  private asRecord(value: any): Record<string, any> {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw new Error('hash value must be an object');
    }
    return value;
  }

  private asArray(value: any): any[] {
    if (!Array.isArray(value)) throw new Error('value must be an array');
    return value;
  }

  private asZSet(value: any): Array<{ value: any; score: number }> {
    const rows = this.asArray(value);
    return rows.map((item) => {
      if (!item || typeof item !== 'object' || !('value' in item)) {
        throw new Error(
          'zset value must be an array of { value, score } objects',
        );
      }
      const score = Number(item.score);
      if (!Number.isFinite(score)) {
        throw new Error('zset score must be a finite number');
      }
      return { value: item.value, score };
    });
  }

  private async scanHash(
    key: string,
    limit: number,
  ): Promise<{ value: Record<string, string>; truncated: boolean }> {
    let cursor = '0';
    const value: Record<string, string> = {};
    do {
      const [nextCursor, rows] = await this.redis.hscan(
        key,
        cursor,
        'COUNT',
        Math.min(limit, 100),
      );
      cursor = nextCursor;
      for (
        let i = 0;
        i < rows.length && Object.keys(value).length < limit;
        i += 2
      ) {
        const field = rows[i];
        const entry = rows[i + 1];
        if (field === undefined || entry === undefined) {
          throw new Error('Redis hash scan returned an incomplete field/value pair');
        }
        value[field] = entry;
      }
    } while (cursor !== '0' && Object.keys(value).length < limit);
    const size = await this.redis.hlen(key);
    return { value, truncated: size > Object.keys(value).length };
  }

  private async scanSet(
    key: string,
    limit: number,
  ): Promise<{ value: string[]; truncated: boolean }> {
    let cursor = '0';
    const value: string[] = [];
    do {
      const [nextCursor, rows] = await this.redis.sscan(
        key,
        cursor,
        'COUNT',
        Math.min(limit, 100),
      );
      cursor = nextCursor;
      for (const row of rows) {
        if (value.length >= limit) break;
        value.push(row);
      }
    } while (cursor !== '0' && value.length < limit);
    const size = await this.redis.scard(key);
    return { value, truncated: size > value.length };
  }

  private async readSize(
    key: string,
    knownType?: RedisAdminValueType,
  ): Promise<number | undefined> {
    const type =
      knownType ?? ((await this.redis.type(key)) as RedisAdminValueType);
    switch (type) {
      case 'string':
        return this.redis.strlen(key);
      case 'hash':
        return this.redis.hlen(key);
      case 'list':
        return this.redis.llen(key);
      case 'set':
        return this.redis.scard(key);
      case 'zset':
        return this.redis.zcard(key);
      case 'stream':
        return this.redis.xlen(key);
      default:
        return undefined;
    }
  }

  private async memoryUsage(key: string): Promise<number | null> {
    try {
      const value = await this.redis.call(
        'MEMORY',
        'USAGE',
        key,
        'SAMPLES',
        MEMORY_USAGE_SAMPLES,
      );
      if (value == null) return null;
      const bytes = typeof value === 'number' ? value : Number(value);
      return Number.isFinite(bytes) ? bytes : null;
    } catch {
      return null;
    }
  }

  private async objectEncoding(key: string): Promise<string | null> {
    try {
      const value = await this.redis.call('OBJECT', 'ENCODING', key);
      return typeof value === 'string' ? value : null;
    } catch {
      return null;
    }
  }

  private async readInfo(section?: string): Promise<string> {
    try {
      return section ? await this.redis.info(section) : await this.redis.info();
    } catch {
      return '';
    }
  }

  private parseInfoSection(info: string): Record<string, string> {
    const out: Record<string, string> = {};
    for (const line of info.split('\r\n')) {
      if (!line || line.startsWith('#')) continue;
      const idx = line.indexOf(':');
      if (idx <= 0) continue;
      out[line.slice(0, idx)] = line.slice(idx + 1);
    }
    return out;
  }

  private parseServerInfo(info: string): RedisServerHealth {
    const parsed = this.parseInfoSection(info);
    return {
      ...(parsed.used_memory ? { usedMemoryBytes: Number(parsed.used_memory) } : {}),
      ...(parsed.maxmemory ? { maxMemoryBytes: Number(parsed.maxmemory) } : {}),
      ...(parsed.mem_fragmentation_ratio
        ? { memFragmentationRatio: Number(parsed.mem_fragmentation_ratio) }
        : {}),
    };
  }

  private evaluateHealth(
    server: RedisServerHealth,
  ): RedisAdminOverview['health'] {
    const warnings: string[] = [];
    let severity: RedisAdminSeverity = 'ok';
    const used = server.usedMemoryBytes ?? 0;
    const max = server.maxMemoryBytes ?? 0;
    if (max > 0) {
      const ratio = used / max;
      if (ratio >= REDIS_MEMORY_ERROR_RATIO) {
        severity = 'error';
        warnings.push(
          `Shared Redis memory pressure is ${this.formatPercent(ratio)} of configured maxmemory.`,
        );
      } else if (ratio >= REDIS_MEMORY_WARNING_RATIO) {
        severity = 'warning';
        warnings.push(
          `Shared Redis memory pressure is ${this.formatPercent(ratio)} of configured maxmemory.`,
        );
      }
    }

    const fragmentation = server.memFragmentationRatio ?? 0;
    if (
      fragmentation >= REDIS_FRAGMENTATION_WARNING_RATIO &&
      used >= REDIS_FRAGMENTATION_WARNING_MIN_USED_BYTES
    ) {
      severity = this.maxSeverity(severity, 'warning');
      warnings.push('Shared Redis memory fragmentation is elevated.');
    }

    return { severity, warnings };
  }

  private maxSeverity(...values: RedisAdminSeverity[]): RedisAdminSeverity {
    if (values.includes('error')) return 'error';
    if (values.includes('warning')) return 'warning';
    return 'ok';
  }

  private formatPercent(value: number): string {
    if (!Number.isFinite(value)) return '0%';
    return `${Math.round(value * 100)}%`;
  }

  private async scanForOverview(): Promise<{
    keys: string[];
    scanned: number;
    complete: boolean;
  }> {
    let cursor = '0';
    const keys: string[] = [];
    do {
      const [nextCursor, rows] = await this.redis.scan(
        cursor,
        'MATCH',
        `${this.nodeName}:*`,
        'COUNT',
        OVERVIEW_SCAN_COUNT,
      );
      cursor = nextCursor;
      keys.push(...rows);
    } while (cursor !== '0' && keys.length < OVERVIEW_SCAN_LIMIT);
    return {
      keys: keys.slice(0, OVERVIEW_SCAN_LIMIT),
      scanned: keys.length,
      complete: cursor === '0',
    };
  }

  private groupKey(summary: RedisAdminKeySummary): {
    name: string;
    systemKind?: NonNullable<RedisAdminSystemMark['systemKind']>;
    namespace?: string;
    scope: RedisAdminNamespaceScope;
  } {
    if (summary.namespaceScope === 'current') {
      const systemKind = this.categoryKind(summary.systemKind);
      return {
        name: systemKind
          ? this.systemKindLabel(systemKind)
          : 'current namespace',
        ...(systemKind !== undefined ? { systemKind } : {}),
        scope: summary.namespaceScope,
      };
    }
    if (summary.reason) {
      return {
        name: summary.reason,
        ...(summary.systemKind !== undefined ? { systemKind: summary.systemKind } : {}),
        ...(summary.namespace !== undefined ? { namespace: summary.namespace } : {}),
        scope: summary.namespaceScope,
      };
    }
    return {
      name: summary.namespace ?? 'global',
      ...(summary.namespace !== undefined ? { namespace: summary.namespace } : {}),
      scope: summary.namespaceScope,
    };
  }

  private normalizeListFilter(
    value: unknown,
  ): RedisAdminSystemKind | 'custom' | 'all' | undefined {
    return typeof value === 'string' && value.length > 0
      ? (value as RedisAdminSystemKind | 'custom' | 'all')
      : undefined;
  }

  private matchesListFilter(
    key: RedisAdminKeySummary,
    filter?: RedisAdminSystemKind | 'custom' | 'all',
  ): boolean {
    if (filter === 'rate_limit' || filter === 'sql_pool_coordination') {
      return key.systemKind === filter;
    }
    if (this.isTransientKey(key)) return false;
    if (!filter || filter === 'all') return true;
    if (filter === 'custom') return !key.isSystem && !key.systemKind;
    return this.categoryKind(key.systemKind) === filter;
  }

  private categoryKind(
    kind?: RedisAdminSystemKind,
  ): RedisAdminSystemKind | undefined {
    return kind === 'user_cache_lock' ? 'user_cache' : kind;
  }

  private isTransientKey(key: RedisAdminKeySummary): boolean {
    return (
      key.systemKind === 'rate_limit' ||
      key.systemKind === 'sql_pool_coordination'
    );
  }

  private async getUserCacheQuota(): Promise<RedisAdminOverview['userCache']> {
    const usedBytes = Math.max(
      0,
      Number(
        (await this.redis.get(
          `${this.nodeName}:user_cache_meta:total_bytes`,
        )) ?? 0,
      ),
    );
    return {
      usedBytes,
      limitBytes: this.userCacheLimitBytes,
      maxValueBytes: this.userCacheMaxValueBytes,
      remainingBytes:
        this.userCacheLimitBytes > 0
          ? Math.max(0, this.userCacheLimitBytes - usedBytes)
          : null,
      evictionPolicy: this.userCacheLimitBytes > 0 ? 'lru' : 'disabled',
    };
  }

  private effectiveListPattern(patternInput: string | undefined): string {
    const pattern = patternInput?.trim() || '*';
    if (pattern.startsWith(`${this.nodeName}:`)) return pattern;
    if (this.isSystemPublicKey(pattern) || pattern === '*') {
      return `${this.nodeName}:${pattern}`;
    }
    if (
      pattern.startsWith('user_cache:') ||
      pattern.startsWith('user_cache_lock:') ||
      pattern.startsWith('user_cache_meta:')
    ) {
      return `${this.nodeName}:${pattern}`;
    }
    if (!pattern.includes(':')) {
      return `${this.nodeName}:user_cache:${pattern}`;
    }
    return `${this.nodeName}:${pattern}`;
  }

  private namespaceForKey(key: string): {
    namespace?: string;
    namespaceScope: RedisAdminNamespaceScope;
  } {
    const queue = this.parseSystemQueueKey(key);
    const namespace = queue?.nodeName || this.parseNamespace(key);
    if (!namespace) return { namespaceScope: 'global' };
    if (namespace === this.nodeName) return { namespaceScope: 'current' };
    return { namespaceScope: 'global' };
  }

  private parseNamespace(key: string): string | undefined {
    if (
      [
        PROVISION_LOCK_KEY,
        SAGA_ORPHAN_RECOVERY_LOCK_KEY,
        MONGO_MIGRATION_SAGA_RECOVERY_LOCK_KEY,
      ].includes(key)
    ) {
      return undefined;
    }
    const index = key.indexOf(':');
    if (index <= 0) return undefined;
    return key.slice(0, index);
  }

  private resolveKey(key: string): string {
    this.assertValidKey(key);
    if (key.startsWith(`${this.nodeName}:`)) return key;
    if (this.isSystemPublicKey(key)) return `${this.nodeName}:${key}`;
    if (
      key.startsWith('user_cache:') ||
      key.startsWith('user_cache_lock:') ||
      key.startsWith('user_cache_meta:')
    ) {
      return `${this.nodeName}:${key}`;
    }
    if (this.isSystemLockKey(key)) {
      return `${this.nodeName}:${key}`;
    }
    return `${this.nodeName}:user_cache:${key}`;
  }

  private async resolveKeyForOperation(key: string): Promise<string> {
    this.assertValidKey(key);
    if (key.startsWith(`${this.nodeName}:`)) return key;
    if (this.isSystemPublicKey(key)) return `${this.nodeName}:${key}`;
    if (
      key.startsWith('user_cache:') ||
      key.startsWith('user_cache_lock:') ||
      key.startsWith('user_cache_meta:')
    ) {
      return `${this.nodeName}:${key}`;
    }
    if (this.isSystemLockKey(key)) {
      return `${this.nodeName}:${key}`;
    }
    const currentNamespaceKey = `${this.nodeName}:${key}`;
    if ((await this.redis.exists(currentNamespaceKey)) > 0) {
      return currentNamespaceKey;
    }
    return `${this.nodeName}:user_cache:${key}`;
  }

  private publicKey(key: string): string {
    const prefix = `${this.nodeName}:`;
    const withoutNode = key.startsWith(prefix) ? key.slice(prefix.length) : key;
    const userPrefix = 'user_cache:';
    return withoutNode.startsWith(userPrefix)
      ? withoutNode.slice(userPrefix.length)
      : withoutNode;
  }

  private isSystemPublicKey(key: string): boolean {
    const firstPart = key.split(':')[0];
    return (
      key.startsWith('runtime_cache:') ||
      key.startsWith('socket.io:') ||
      key.startsWith('runtime-monitor:') ||
      key.startsWith('cluster-telemetry:') ||
      Object.values(SYSTEM_QUEUES).includes(firstPart as any)
    );
  }

  private isSystemLockKey(key: string): boolean {
    const lockKeys = [
      PROVISION_LOCK_KEY,
      SAGA_ORPHAN_RECOVERY_LOCK_KEY,
      MONGO_MIGRATION_SAGA_RECOVERY_LOCK_KEY,
    ];
    return lockKeys.some(
      (lockKey) =>
        key === lockKey || key === `${this.nodeName}:${lockKey}`,
    );
  }

  private assertPositiveTtlSeconds(value: any): void {
    const ttl = Number(value);
    if (!Number.isInteger(ttl) || ttl <= 0) {
      throw new Error('ttlSeconds must be a positive integer or null');
    }
  }

  private lifecycleTtlSeconds(): number {
    const ttlMs = this.runtimeNamespaceLifecycleService?.getKeyTtlMs();
    if (!ttlMs || ttlMs <= 0) {
      throw new Error('Runtime namespace lifecycle TTL is required');
    }
    return Math.max(1, Math.ceil(ttlMs / 1000));
  }

  private redisTransaction(): ReturnType<Redis['pipeline']> {
    const redis = this.redis as Redis & {
      multi?: () => ReturnType<Redis['pipeline']>;
    };
    return typeof redis.multi === 'function'
      ? redis.multi()
      : this.redis.pipeline();
  }

  private isReadableKey(key: string): boolean {
    return (
      key.startsWith(`${this.nodeName}:`) ||
      key.startsWith('coord:sql:pool:') ||
      [
        PROVISION_LOCK_KEY,
        SAGA_ORPHAN_RECOVERY_LOCK_KEY,
        MONGO_MIGRATION_SAGA_RECOVERY_LOCK_KEY,
      ].includes(key)
    );
  }

  private systemKindLabel(
    kind: NonNullable<RedisAdminSystemMark['systemKind']>,
  ) {
    switch (kind) {
      case 'runtime_cache':
        return 'runtime cache';
      case 'user_cache':
      case 'user_cache_lock':
        return 'user cache';
      case 'bullmq':
        return 'BullMQ';
      case 'socket_io':
        return 'Socket.IO';
      case 'runtime_monitor':
        return 'runtime monitor';
      case 'sql_pool_coordination':
        return 'SQL pool';
      case 'rate_limit':
        return 'rate limit';
      case 'system_lock':
        return 'system lock';
    }
  }

  private async getBuffer(key: string): Promise<Buffer | null> {
    const redisWithBuffer = this.redis as Redis & {
      getBuffer?: (key: string) => Promise<Buffer | null>;
    };
    if (typeof redisWithBuffer.getBuffer === 'function') {
      return redisWithBuffer.getBuffer(key);
    }
    const raw = await this.redis.get(key);
    return raw == null ? null : Buffer.from(raw);
  }

  private async readStringValue(key: string): Promise<string | null> {
    const raw = await this.getBuffer(key);
    if (!raw) return null;
    const text = raw.toString('utf8');
    if (this.isLikelyText(text)) return text;
    return `[binary value, ${raw.length} bytes]`;
  }

  private isLikelyText(value: string): boolean {
    if (value.includes('\uFFFD')) return false;
    return !/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/.test(value);
  }

  private parseSystemQueueKey(
    key: string,
  ): { nodeName: string; queueName: string; suffix: string[] } | null {
    const parts = key.split(':');
    for (let i = 0; i < parts.length; i++) {
      const part = parts[i];
      if (part === undefined || !Object.values(SYSTEM_QUEUES).includes(part as any)) continue;
      const nodeName = parts.slice(0, i).filter(Boolean).join(':');
      return {
        nodeName: nodeName || 'default',
        queueName: part,
        suffix: parts.slice(i + 1).filter((item) => item.length > 0),
      };
    }
    return null;
  }

  private clampCount(value: any, fallback: number, max: number): number {
    const count = Number(value ?? fallback);
    if (!Number.isFinite(count)) return fallback;
    return Math.max(1, Math.min(max, Math.trunc(count)));
  }

  private assertCanModify(key: string): void {
    this.assertValidKey(key);
    const mark = this.markSystemKey(key);
    if (!mark.modifiable) {
      throw new AuthorizationException(
        `Redis key is system-managed and cannot be modified: ${mark.reason}`,
        { key, reason: mark.reason },
      );
    }
  }

  private isUserCacheDataKey(key: string): boolean {
    return key.startsWith(`${this.nodeName}:user_cache:`);
  }

  private assertValidKey(key: string): void {
    if (!key || typeof key !== 'string') {
      throw new Error('key is required');
    }
  }
}
