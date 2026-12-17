import type { ClientIpRequest } from '../types/client-ip.types';
import { readForwardedClientContext } from './client-context.util';
import {
  compileCidrList,
  isParsedIpInCompiledRanges,
  parseForwardedIp,
  parseIpAddress,
} from './ip-address.util';

const CLOUDFLARE_RANGES = [
  '173.245.48.0/20',
  '103.21.244.0/22',
  '103.22.200.0/22',
  '103.31.4.0/22',
  '141.101.64.0/18',
  '108.162.192.0/18',
  '190.93.240.0/20',
  '188.114.96.0/20',
  '197.234.240.0/22',
  '198.41.128.0/17',
  '162.158.0.0/15',
  '104.16.0.0/13',
  '104.24.0.0/14',
  '172.64.0.0/13',
  '131.0.72.0/22',
  '2400:cb00::/32',
  '2606:4700::/32',
  '2803:f800::/32',
  '2405:b500::/32',
  '2405:8100::/32',
  '2a06:98c0::/29',
  '2c0f:f248::/32',
];

const INTERNAL_PROXY_RANGES = [
  '127.0.0.0/8',
  '10.0.0.0/8',
  '172.16.0.0/12',
  '192.168.0.0/16',
  '::1/128',
  'fc00::/7',
  'fe80::/10',
];

const COMPILED_CLOUDFLARE_RANGES = compileCidrList(CLOUDFLARE_RANGES);
const COMPILED_INTERNAL_PROXY_RANGES = compileCidrList(INTERNAL_PROXY_RANGES);
const COMPILED_CF_PSEUDO_IPV4_RANGES = compileCidrList(['240.0.0.0/4']);

function forwardedEntries(headers: Record<string, unknown>): unknown[] {
  if (headers['x-forwarded-for'] !== undefined) {
    const value = headers['x-forwarded-for'];
    return typeof value === 'string' ? value.split(',').slice(-64) : [null];
  }
  if (headers.forwarded !== undefined) {
    if (typeof headers.forwarded !== 'string') return [null];
    return headers.forwarded
      .split(',')
      .slice(-64)
      .map((entry) => {
        const matches = entry
          .split(';')
          .map((part) => part.trim())
          .filter((part) => /^for=/i.test(part));
        const [match] = matches;
        if (matches.length !== 1 || match === undefined) return null;
        const value = match.slice(4).trim();
        return value.startsWith('"') && value.endsWith('"')
          ? value.slice(1, -1)
          : value;
      });
  }
  return headers['x-real-ip'] !== undefined ? [headers['x-real-ip']] : [];
}

export function resolveClientIpFromRequest(req: ClientIpRequest): string {
  const forwardedContext = readForwardedClientContext(req);
  const headers = forwardedContext?.headers ?? req.headers ?? {};
  const peer = parseIpAddress(
    forwardedContext?.peerIp ??
      req.socket?.remoteAddress ??
      req.connection?.remoteAddress,
  );
  if (!peer) return 'unknown';
  let current = peer;
  const entries = forwardedEntries(headers);

  for (let index = entries.length - 1; ; index--) {
    if (isParsedIpInCompiledRanges(current, COMPILED_CLOUDFLARE_RANGES)) {
      const connecting = parseIpAddress(headers['cf-connecting-ip']);
      if (connecting) {
        const ipv6 = parseIpAddress(headers['cf-connecting-ipv6']);
        return ipv6 &&
          ipv6.version === 6 &&
          isParsedIpInCompiledRanges(connecting, COMPILED_CF_PSEUDO_IPV4_RANGES)
          ? ipv6.canonical
          : connecting.canonical;
      }
      if (headers['cf-connecting-ip'] !== undefined) return current.canonical;
    } else if (
      !isParsedIpInCompiledRanges(current, COMPILED_INTERNAL_PROXY_RANGES)
    ) {
      return current.canonical;
    }
    if (index < 0) return current.canonical;
    const next = parseForwardedIp(entries[index]);
    if (!next) return current.canonical;
    current = next;
  }
}
