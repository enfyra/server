import { createHash } from 'node:crypto';
import type { RedisScriptClient } from '../types/redis-script.types';

const scriptShaCache = new Map<string, string>();

export function getRedisScriptSha(script: string): string {
  let sha = scriptShaCache.get(script);
  if (!sha) {
    sha = createHash('sha1').update(script).digest('hex');
    scriptShaCache.set(script, sha);
  }
  return sha;
}

export async function evalRedisScript(
  redis: RedisScriptClient,
  script: string,
  numKeys: number,
  ...args: Array<string | number>
): Promise<unknown> {
  if (typeof redis.evalsha !== 'function') {
    return redis.eval(script, numKeys, ...args);
  }
  const sha = getRedisScriptSha(script);
  try {
    return await redis.evalsha(sha, numKeys, ...args);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (message.includes('NOSCRIPT')) {
      return redis.eval(script, numKeys, ...args);
    }
    throw error;
  }
}
