import { describe, expect, it, vi } from 'vitest';
import { RedisAdminService } from '../../src/modules/admin';

class FakePipeline {
  private readonly ops: Array<() => void> = [];

  constructor(private readonly redis: FakeRedis) {}

  del(key: string) {
    this.ops.push(() => this.redis.delSync(key));
    return this;
  }

  set(key: string, value: string) {
    this.ops.push(() => this.redis.setSync(key, value));
    return this;
  }

  hset(key: string, field: string, value: string) {
    this.ops.push(() => this.redis.hsetSync(key, field, value));
    return this;
  }

  rpush(key: string, value: string) {
    this.ops.push(() => this.redis.rpushSync(key, value));
    return this;
  }

  sadd(key: string, value: string) {
    this.ops.push(() => this.redis.saddSync(key, value));
    return this;
  }

  zadd(key: string, score: number, value: string) {
    this.ops.push(() => this.redis.zaddSync(key, score, value));
    return this;
  }

  expire(key: string, ttl: number) {
    this.ops.push(() => this.redis.expireSync(key, ttl));
    return this;
  }

  async exec() {
    for (const op of this.ops) op();
    return [];
  }
}

class FakeRedis {
  values = new Map<string, { type: string; value: any; ttl: number }>();
  infoOverrides: Record<string, string> = {};
  infoSections: Array<string | undefined> = [];
  typeCalls = 0;
  evalBatches: number[] = [];
  memoryCalls: Array<unknown[]> = [];

  pipeline() {
    return new FakePipeline(this);
  }

  async info(section?: string) {
    this.infoSections.push(section);
    if (section === 'keyspace') return '# Keyspace\r\ndb0:keys=2,expires=1\r\n';
    return [
      '# Server',
      'redis_version:7.2.0',
      'redis_mode:standalone',
      'os:Darwin 24.0 arm64',
      'arch_bits:64',
      'process_id:123',
      'tcp_port:6379',
      'configured_hz:10',
      'uptime_in_seconds:99',
      '# Clients',
      'connected_clients:3',
      '# Memory',
      `used_memory:${this.infoOverrides.used_memory ?? '1048576'}`,
      `used_memory_human:${this.infoOverrides.used_memory_human ?? '1.00M'}`,
      `maxmemory:${this.infoOverrides.maxmemory ?? '2097152'}`,
      `maxmemory_human:${this.infoOverrides.maxmemory_human ?? '2.00M'}`,
      'total_system_memory:17179869184',
      'total_system_memory_human:16.00G',
      'mem_allocator:libc',
      `mem_fragmentation_ratio:${this.infoOverrides.mem_fragmentation_ratio ?? '1.25'}`,
      '# CPU',
      'used_cpu_sys:1.5',
      'used_cpu_user:2.5',
      'used_cpu_sys_children:0.1',
      'used_cpu_user_children:0.2',
      '# Replication',
      'role:master',
      '',
    ].join('\r\n');
  }

  async dbsize() {
    return this.values.size;
  }

  async scan(cursor: string, ...args: any[]) {
    const matchIndex = args.findIndex((item) => item === 'MATCH');
    const pattern = matchIndex >= 0 ? String(args[matchIndex + 1]) : '*';
    const regex = new RegExp(
      `^${pattern.replace(/[.+^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*')}$`,
    );
    return [
      '0',
      cursor === '0'
        ? [...this.values.keys()].filter((key) => regex.test(key))
        : [],
    ];
  }

  async type(key: string) {
    this.typeCalls += 1;
    return this.values.get(key)?.type ?? 'none';
  }

  async ttl(key: string) {
    return this.values.get(key)?.ttl ?? -2;
  }

  async pttl(key: string) {
    const ttl = this.values.get(key)?.ttl;
    return ttl == null ? -2 : ttl < 0 ? ttl : ttl * 1000;
  }

  async strlen(key: string) {
    return String(this.values.get(key)?.value ?? '').length;
  }

  async hlen(key: string) {
    return Object.keys(this.values.get(key)?.value ?? {}).length;
  }

  async llen(key: string) {
    return (this.values.get(key)?.value ?? []).length;
  }

  async scard(key: string) {
    return (this.values.get(key)?.value ?? new Set()).size;
  }

  async zcard(key: string) {
    return (this.values.get(key)?.value ?? []).length;
  }

  async xlen() {
    return 0;
  }

  async get(key: string) {
    return this.values.get(key)?.value ?? null;
  }

  async exists(key: string) {
    return this.values.has(key) ? 1 : 0;
  }

  async getBuffer(key: string) {
    const value = this.values.get(key)?.value;
    if (Buffer.isBuffer(value)) return value;
    return value == null ? null : Buffer.from(String(value));
  }

  async hscan(key: string) {
    const value = this.values.get(key)?.value ?? {};
    return [
      '0',
      Object.entries(value).flatMap(([field, item]) => [field, item]),
    ];
  }

  async lrange(key: string, start: number, end: number) {
    return (this.values.get(key)?.value ?? []).slice(start, end + 1);
  }

  async sscan(key: string) {
    return ['0', [...(this.values.get(key)?.value ?? new Set())]];
  }

  async zrange(key: string) {
    return (this.values.get(key)?.value ?? []).flatMap((item: any) => [
      item.value,
      String(item.score),
    ]);
  }

  async xrange() {
    return [];
  }

  async call(command: string, subcommand: string, key: string, ...rest: any[]) {
    if (command === 'MEMORY' && subcommand === 'USAGE') {
      this.memoryCalls.push([command, subcommand, key, ...rest]);
      return this.values.has(key) ? 64 : null;
    }
    if (command === 'OBJECT' && subcommand === 'ENCODING') {
      return this.values.has(key) ? 'raw' : null;
    }
    return null;
  }

  async eval(_script: string, numKeys: number, ...args: Array<string | number>) {
    const keys = args.slice(0, numKeys).map(String);
    const samples = args[numKeys];
    this.evalBatches.push(keys.length);
    const out = [];
    for (const key of keys) {
      const entry = this.values.get(key);
      const t = entry?.type ?? 'none';
      const ttl = entry?.ttl ?? -2;
      const pttl = ttl < 0 ? ttl : ttl * 1000;
      let size: number | null = null;
      if (t === 'string') size = await this.strlen(key);
      else if (t === 'hash') size = await this.hlen(key);
      else if (t === 'list') size = await this.llen(key);
      else if (t === 'set') size = await this.scard(key);
      else if (t === 'zset') size = await this.zcard(key);
      else if (t === 'stream') size = await this.xlen();
      let mem: number | null = null;
      try {
        const raw = await this.call('MEMORY', 'USAGE', key, 'SAMPLES', samples);
        mem = typeof raw === 'number' ? raw : null;
      } catch {
        mem = null;
      }
      out.push([t, ttl, pttl, size, mem]);
    }
    return out;
  }

  async del(key: string) {
    return this.delSync(key);
  }

  async expire(key: string, ttl: number) {
    this.expireSync(key, ttl);
    return 1;
  }

  delSync(key: string) {
    const existed = this.values.delete(key);
    return existed ? 1 : 0;
  }

  setSync(key: string, value: string) {
    this.values.set(key, { type: 'string', value, ttl: -1 });
  }

  hsetSync(key: string, field: string, value: string) {
    const current = this.values.get(key)?.value ?? {};
    current[field] = value;
    this.values.set(key, { type: 'hash', value: current, ttl: -1 });
  }

  rpushSync(key: string, value: string) {
    const current = this.values.get(key)?.value ?? [];
    current.push(value);
    this.values.set(key, { type: 'list', value: current, ttl: -1 });
  }

  saddSync(key: string, value: string) {
    const current = this.values.get(key)?.value ?? new Set<string>();
    current.add(value);
    this.values.set(key, { type: 'set', value: current, ttl: -1 });
  }

  zaddSync(key: string, score: number, value: string) {
    const current = this.values.get(key)?.value ?? [];
    current.push({ score, value });
    this.values.set(key, { type: 'zset', value: current, ttl: -1 });
  }

  expireSync(key: string, ttl: number) {
    const value = this.values.get(key);
    if (value) value.ttl = ttl;
  }
}

function makeService(redis = new FakeRedis()) {
  const lifecycleTtlMs = 30 * 60 * 1000;
  const userCacheService = {
    getQuota: () => ({ limitBytes: 0, maxValueBytes: 0 }),
    async set(key: string, value: any, ttlMs: number) {
      redis.values.set(`app-a:user_cache:${key}`, {
        type: 'string',
        value: typeof value === 'string' ? value : JSON.stringify(value),
        ttl: ttlMs > 0 ? ttlMs / 1000 : lifecycleTtlMs / 1000,
      });
    },
    async deleteKey(key: string) {
      await redis.del(`app-a:user_cache:${key}`);
    },
  };
  return {
    redis,
    service: new RedisAdminService({
      redis: redis as any,
      envService: {
        get: (key: string) => (key === 'NODE_NAME' ? 'app-a' : 0),
      } as any,
      userCacheService: userCacheService as any,
      runtimeNamespaceLifecycleService: {
        getKeyTtlMs: () => lifecycleTtlMs,
      } as any,
    }),
  };
}

describe('RedisAdminService', () => {
  it('returns an overview limited to the current namespace', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:user:key', 'value');
    redis.setSync('app-b:user:key', 'external');

    const overview = await service.getOverview();

    expect(overview.health).toEqual({
      severity: 'ok',
      warnings: [],
    });
    expect(overview.userCache).toEqual(
      expect.objectContaining({
        usedBytes: 0,
        limitBytes: 0,
        maxValueBytes: 0,
        remainingBytes: null,
        evictionPolicy: 'disabled',
      }),
    );
    expect(overview.keyCount).toBe(1);
    expect(overview.scanned).toBe(1);
    expect(overview).not.toHaveProperty('server');
    expect(overview).not.toHaveProperty('keyspace');
    expect(overview.groups[0]).toEqual(
      expect.objectContaining({
        name: 'current namespace',
        system: false,
      }),
    );
    expect(overview.groups[0]).not.toHaveProperty('systemKind');
    expect(overview.topKeys[0]).toEqual(
      expect.objectContaining({ key: 'user:key', modifiable: true }),
    );
  });

  it('reads empty hash field values without inventing missing entries', async () => {
    const { redis, service } = makeService();
    redis.values.set('app-a:custom:hash', { type: 'hash', value: { empty: '', filled: 'value' }, ttl: -1 });
    expect((await service.getKey('custom:hash')).value).toEqual({ empty: '', filled: 'value' });
  });

  it('rejects incomplete Redis hash pairs rather than returning a partial value', async () => {
    const { redis, service } = makeService();
    redis.values.set('app-a:custom:hash', { type: 'hash', value: { field: 'value' }, ttl: -1 });
    const scan = vi.spyOn(redis, 'hscan').mockResolvedValue(['0', ['field']]);
    try {
      await expect(service.getKey('custom:hash')).rejects.toThrow('Redis hash scan returned an incomplete field/value pair');
    } finally { scan.mockRestore(); }
  });

  it('does not warn for high Redis fragmentation on tiny datasets', async () => {
    const { redis, service } = makeService();
    redis.infoOverrides = {
      used_memory: String(3 * 1024 * 1024),
      used_memory_human: '3.00M',
      maxmemory: '0',
      maxmemory_human: '0B',
      mem_fragmentation_ratio: '3.2',
    };

    const overview = await service.getOverview();

    expect(overview.health).toEqual({
      severity: 'ok',
      warnings: [],
    });
  });

  it('warns for high Redis fragmentation when memory usage is meaningful', async () => {
    const { redis, service } = makeService();
    redis.infoOverrides = {
      used_memory: String(128 * 1024 * 1024),
      used_memory_human: '128.00M',
      maxmemory: '0',
      maxmemory_human: '0B',
      mem_fragmentation_ratio: '2.4',
    };

    const overview = await service.getOverview();

    expect(overview.health).toEqual({
      severity: 'warning',
      warnings: ['Shared Redis memory fragmentation is elevated.'],
    });
  });

  it('reports Redis memory pressure from configured maxmemory', async () => {
    const { redis, service } = makeService();
    redis.infoOverrides = {
      used_memory: String(96 * 1024 * 1024),
      used_memory_human: '96.00M',
      maxmemory: String(100 * 1024 * 1024),
      maxmemory_human: '100.00M',
    };

    const overview = await service.getOverview();

    expect(overview.health).toEqual({
      severity: 'error',
      warnings: ['Shared Redis memory pressure is 96% of configured maxmemory.'],
    });
  });

  it('allows modifying normal keys', async () => {
    const { redis, service } = makeService();

    const detail = await service.setKey({
      key: 'user:feature-flag',
      type: 'string',
      value: { enabled: true },
      ttlSeconds: 60,
    });

    expect(detail).toEqual(
      expect.objectContaining({
        key: 'user:feature-flag',
        type: 'string',
        ttlSeconds: 60,
        modifiable: true,
        systemKind: 'user_cache',
        value: '{"enabled":true}',
      }),
    );
    expect(redis.values.has('app-a:user_cache:user:feature-flag')).toBe(true);
  });

  it('uses lifecycle ttl instead of persisting custom keys', async () => {
    const { redis, service } = makeService();

    const detail = await service.setKey({
      key: 'user:lifecycle-default',
      type: 'string',
      value: 'enabled',
    });

    expect(detail.ttlSeconds).toBe(1800);
    expect(
      redis.values.get('app-a:user_cache:user:lifecycle-default')?.ttl,
    ).toBe(1800);

    await service.expireKey('user:lifecycle-default', 120);
    expect(
      redis.values.get('app-a:user_cache:user:lifecycle-default')?.ttl,
    ).toBe(120);

    await service.expireKey('user:lifecycle-default', null);
    expect(
      redis.values.get('app-a:user_cache:user:lifecycle-default')?.ttl,
    ).toBe(1800);
  });

  it.each([
    ['hash', { field: 'value' }],
    ['list', ['a', 'b']],
    ['set', ['a', 'b']],
    ['zset', [{ value: 'a', score: 1 }]],
  ] as const)('uses lifecycle ttl for raw %s writes', async (type, value) => {
    const { redis, service } = makeService();
    redis.setSync(`app-a:custom:${type}`, 'old');

    await service.setKey({
      key: `custom:${type}`,
      type,
      value,
    });

    expect(redis.values.get(`app-a:custom:${type}`)?.ttl).toBe(1800);
  });

  it('searches editable keys through the $cache user_cache namespace', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:user_cache:feature', 'enabled');

    const listed = await service.listKeys({ pattern: 'feature' });
    const detail = await service.getKey('feature');

    expect(listed.keys[0]).toEqual(
      expect.objectContaining({
        key: 'feature',
        systemKind: 'user_cache',
        modifiable: true,
      }),
    );
    expect(detail.value).toBe('enabled');
  });

  it('modifies existing current namespace keys without forcing them into $cache', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:user:0c94ba93-5440-4038-80f6-919e9787aabf', 'legacy');

    const detail = await service.getKey(
      'user:0c94ba93-5440-4038-80f6-919e9787aabf',
    );
    expect(detail.value).toBe('legacy');

    await expect(
      service.deleteKey('user:0c94ba93-5440-4038-80f6-919e9787aabf'),
    ).resolves.toEqual({ deleted: 1 });
    expect(
      redis.values.has('app-a:user:0c94ba93-5440-4038-80f6-919e9787aabf'),
    ).toBe(false);
    expect(
      redis.values.has(
        'app-a:user_cache:user:0c94ba93-5440-4038-80f6-919e9787aabf',
      ),
    ).toBe(false);
  });

  it('marks user cache quota trackers as editable user cache, not system', async () => {
    const { redis, service } = makeService();
    redis.hsetSync('app-a:user_cache_meta:sizes', 'feature', '7');

    const detail = await service.getKey('user_cache_meta:sizes');

    expect(detail).toEqual(
      expect.objectContaining({
        key: 'user_cache_meta:sizes',
        isSystem: false,
        modifiable: true,
        systemKind: 'user_cache',
        reason: '$cache quota tracker',
      }),
    );

    await service.setKey({
      key: 'user_cache_meta:sizes',
      type: 'hash',
      value: { feature: '8' },
    });
    const updated = await service.getKey('user_cache_meta:sizes');
    expect(updated.value).toEqual({ feature: '8' });

    await expect(service.deleteKey('user_cache_meta:sizes')).resolves.toEqual({
      deleted: 1,
    });
  });

  it('reports millisecond TTL and protects user-cache locks', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:user_cache_lock:renewal', 'owner-token');
    redis.expireSync('app-a:user_cache_lock:renewal', 5);

    const detail = await service.getKey('user_cache_lock:renewal');

    expect(detail).toEqual(
      expect.objectContaining({
        key: 'user_cache_lock:renewal',
        ttlSeconds: 5,
        ttlMilliseconds: 5000,
        isSystem: true,
        modifiable: false,
        systemKind: 'user_cache_lock',
        reason: '$cache distributed lock',
      }),
    );
    await expect(service.deleteKey('user_cache_lock:renewal')).rejects.toMatchObject({
      statusCode: 403,
      errorCode: 'AUTHORIZATION_ERROR',
    });
  });

  it('groups user-cache locks with user cache instead of a separate category', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:user_cache:report:daily', 'value');
    redis.setSync('app-a:user_cache_lock:quota-renewal:24', 'owner-token');

    const overview = await service.getOverview();
    const listed = await service.listKeys({ filter: 'user_cache' });

    expect(overview.groups).toEqual([
      expect.objectContaining({
        name: 'user cache',
        systemKind: 'user_cache',
        count: 2,
      }),
    ]);
    expect(listed.keys.map((item) => item.key).sort()).toEqual([
      'report:daily',
      'user_cache_lock:quota-renewal:24',
    ]);
  });

  it('marks system keys and blocks mutation', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:runtime_cache:metadata', 'snapshot');

    const detail = await service.getKey('app-a:runtime_cache:metadata');

    expect(detail).toEqual(
      expect.objectContaining({
        key: 'runtime_cache:metadata',
        isSystem: true,
        modifiable: false,
        reason: 'runtime cache snapshot',
      }),
    );
    await expect(
      service.deleteKey('app-a:runtime_cache:metadata'),
    ).rejects.toMatchObject({
      statusCode: 403,
      errorCode: 'AUTHORIZATION_ERROR',
    });
  });

  it('formats current BullMQ queue keys for admin display', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:sys_session-cleanup:events', '1');

    const detail = await service.getKey('sys_session-cleanup:events');

    expect(detail).toEqual(
      expect.objectContaining({
        key: 'sys_session-cleanup:events',
        isSystem: true,
        modifiable: false,
        systemKind: 'bullmq',
        reason: 'BullMQ system queue sys_session-cleanup',
      }),
    );
  });

  it('does not list external namespaces', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:runtime_cache:metadata', 'snapshot');
    redis.setSync('enfyra_bench_1:sys_session-cleanup:events', '1');

    const current = await service.listKeys({});
    const overview = await service.getOverview();

    expect(current.keys.map((item) => item.key)).toEqual([
      'runtime_cache:metadata',
    ]);
    expect(overview.groups[0]).toEqual(
      expect.objectContaining({
        name: 'runtime cache',
        system: true,
        systemKind: 'runtime_cache',
      }),
    );
    expect(current.keys).not.toEqual(
      expect.arrayContaining([
        expect.objectContaining({ namespace: 'enfyra_bench_1' }),
      ]),
    );
  });

  it('auto-scopes searches and reads to the current NODE_NAME', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:runtime_cache:metadata', 'snapshot');
    redis.setSync('external:runtime_cache:metadata', 'snapshot');

    const result = await service.listKeys({
      pattern: 'runtime_cache:*',
    });
    const detail = await service.getKey('runtime_cache:metadata');

    expect(result.keys.map((item) => item.key)).toEqual([
      'runtime_cache:metadata',
    ]);
    expect(detail).toEqual(
      expect.objectContaining({
        key: 'runtime_cache:metadata',
        namespaceScope: 'current',
      }),
    );
  });

  it('hides current BullMQ namespace while preserving read round trips', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:sys_ws-event:meta', '1');

    const listed = await service.listKeys({
      pattern: 'sys_ws-event:*',
    });
    const detail = await service.getKey('sys_ws-event:meta');

    expect(listed.keys[0]).toEqual(
      expect.objectContaining({
        key: 'sys_ws-event:meta',
        isSystem: true,
        systemKind: 'bullmq',
        reason: 'BullMQ system queue sys_ws-event',
        namespaceScope: 'current',
      }),
    );
    expect(detail.key).toBe('sys_ws-event:meta');
    expect(detail.value).toBe('1');
  });

  it('does not dump binary string values into admin details', async () => {
    const { redis, service } = makeService();
    redis.values.set('app-a:runtime_cache:metadata', {
      type: 'string',
      value: Buffer.from([0, 1, 2, 3, 4]),
      ttl: -1,
    });

    const detail = await service.getKey('runtime_cache:metadata');

    expect(detail.value).toBe('[binary value, 5 bytes]');
  });

  it('treats a non-string filter as unfiltered instead of matching nothing', async () => {
    const { redis, service } = makeService();
    redis.setSync('app-a:runtime_cache:metadata', 'snapshot');

    const injected = await service.listKeys({
      filter: {} as any,
    });
    const empty = await service.listKeys({ filter: '' as any });
    const all = await service.listKeys({ filter: 'all' });

    expect(injected.keys.map((item) => item.key)).toEqual([
      'runtime_cache:metadata',
    ]);
    expect(empty.keys.map((item) => item.key)).toEqual([
      'runtime_cache:metadata',
    ]);
    expect(all.keys.map((item) => item.key)).toEqual([
      'runtime_cache:metadata',
    ]);
  });

  it('uses INFO memory, SAMPLES 5, and batched EVALSHA in getOverview', async () => {
    const { redis, service } = makeService();
    for (let i = 0; i < 120; i++) {
      redis.setSync(`app-a:user:k${i}`, `val-${i}`);
    }

    const overview = await service.getOverview();

    expect(overview.keyCount).toBe(120);
    expect(redis.infoSections).toContain('memory');
    expect(redis.infoSections).not.toContain(undefined);
    expect(redis.typeCalls).toBe(0);
    expect(redis.evalBatches).toEqual([100, 20]);
    expect(redis.memoryCalls[0]).toEqual([
      'MEMORY',
      'USAGE',
      'app-a:user:k0',
      'SAMPLES',
      5,
    ]);

    await service.getKey('user:k0');
    expect(redis.memoryCalls.at(-1)).toEqual([
      'MEMORY',
      'USAGE',
      'app-a:user:k0',
      'SAMPLES',
      5,
    ]);
  });
});
