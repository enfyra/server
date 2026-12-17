import { isIP } from 'node:net';
import ipaddr from 'ipaddr.js';
import type {
  CompiledIpRange,
  Ipv6Parts,
  ParsedIpAddress,
} from '../types/ip-address.types';

function toIpv4Int(octets: readonly number[]): number {
  return (
    (((octets[0] ?? 0) << 24) |
      ((octets[1] ?? 0) << 16) |
      ((octets[2] ?? 0) << 8) |
      (octets[3] ?? 0)) >>>
    0
  );
}

function toIpv6Parts(parts: readonly number[]): Ipv6Parts {
  return [
    parts[0] ?? 0,
    parts[1] ?? 0,
    parts[2] ?? 0,
    parts[3] ?? 0,
    parts[4] ?? 0,
    parts[5] ?? 0,
    parts[6] ?? 0,
    parts[7] ?? 0,
  ];
}

export function parseIpAddress(value: unknown): ParsedIpAddress | null {
  if (typeof value !== 'string') return null;
  const ip = value.trim();
  if (!isIP(ip) || ip.includes('%')) return null;
  const processed = ipaddr.process(ip);
  const canonical = processed.toString();
  if (processed.kind() === 'ipv4') {
    return {
      version: 4,
      value: toIpv4Int((processed as ipaddr.IPv4).octets),
      canonical,
    };
  }
  return {
    version: 6,
    parts: toIpv6Parts((processed as ipaddr.IPv6).parts),
    canonical,
  };
}

export function parseForwardedIp(value: unknown): ParsedIpAddress | null {
  if (typeof value !== 'string') return null;
  const token = value.trim();
  const plain = parseIpAddress(token);
  if (plain) return plain;
  const endpoint =
    token.match(/^\[([^\]]+)\](?::(\d{1,5}))?$/) ??
    token.match(/^([^:]+):(\d{1,5})$/);
  if (!endpoint || (endpoint[2] && Number(endpoint[2]) > 65535)) return null;
  return parseIpAddress(endpoint[1]);
}

export function normalizeIpAddress(value: unknown): string | null {
  return parseIpAddress(value)?.canonical ?? null;
}

export function normalizeForwardedIp(value: unknown): string | null {
  return parseForwardedIp(value)?.canonical ?? null;
}

export function compileCidrPattern(pattern: string): CompiledIpRange | null {
  const parts = pattern.trim().split('/');
  const [rangeText, bitsText] = parts;
  if (rangeText === undefined || parts.length > 2) return null;
  const parsed = parseIpAddress(rangeText);
  if (!parsed) return null;

  if (parts.length === 1) {
    if (parsed.version === 4) {
      return { version: 4, net: parsed.value, mask: 0xffffffff };
    }
    return { version: 6, parts: parsed.parts, bits: 128 };
  }

  if (bitsText === undefined || !/^\d{1,3}$/.test(bitsText)) return null;
  let bits = Number(bitsText);
  if (rangeText.includes(':') && parsed.version === 4 && bits >= 96) {
    bits -= 96;
  }
  if (bits > (parsed.version === 4 ? 32 : 128)) return null;

  if (parsed.version === 4) {
    const mask = bits === 0 ? 0 : (0xffffffff << (32 - bits)) >>> 0;
    return { version: 4, net: (parsed.value & mask) >>> 0, mask };
  }
  return { version: 6, parts: parsed.parts, bits };
}

export function compileCidrList(
  patterns: readonly string[],
): CompiledIpRange[] {
  const compiled: CompiledIpRange[] = [];
  for (const pattern of patterns) {
    if (typeof pattern !== 'string') continue;
    const range = compileCidrPattern(pattern);
    if (range) compiled.push(range);
  }
  return compiled;
}

function isParsedIpInCompiledRange(
  parsed: ParsedIpAddress,
  range: CompiledIpRange,
): boolean {
  if (parsed.version !== range.version) return false;
  if (parsed.version === 4 && range.version === 4) {
    return ((parsed.value & range.mask) >>> 0) === range.net;
  }
  if (parsed.version === 6 && range.version === 6) {
    const fullGroups = range.bits >> 4;
    for (let i = 0; i < fullGroups; i++) {
      if (parsed.parts[i] !== range.parts[i]) return false;
    }
    const remainingBits = range.bits & 15;
    if (remainingBits > 0) {
      const mask = (0xffff << (16 - remainingBits)) & 0xffff;
      if (
        ((parsed.parts[fullGroups] ?? 0) & mask) !==
        ((range.parts[fullGroups] ?? 0) & mask)
      ) {
        return false;
      }
    }
    return true;
  }
  return false;
}

export function isParsedIpInCompiledRanges(
  parsed: ParsedIpAddress,
  ranges: readonly CompiledIpRange[],
): boolean {
  for (const range of ranges) {
    if (isParsedIpInCompiledRange(parsed, range)) return true;
  }
  return false;
}

export function isIpInRange(ip: string, pattern: string): boolean {
  const parsed = parseIpAddress(ip);
  if (!parsed) return false;
  const range = compileCidrPattern(pattern);
  if (!range) return false;
  return isParsedIpInCompiledRange(parsed, range);
}
