import type { Redis } from 'ioredis';

export type RedisScriptClient = Pick<Redis, 'eval'> &
  Partial<Pick<Redis, 'evalsha'>>;
