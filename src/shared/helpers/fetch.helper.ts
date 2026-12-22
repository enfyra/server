import { lookup as dnsLookup } from 'dns';
import { lookup } from 'dns/promises';
import { getIoAbortSignal } from '@enfyra/kernel';
import ipaddr from 'ipaddr.js';
import { isIP } from 'net';
import { Agent as UndiciAgent, fetch as undiciFetch } from 'undici';

export type FetchHelper = (
  url: string,
  options?: {
    method?: string;
    headers?: Record<string, string>;
    query?: Record<string, any>;
    body?: any;
    timeoutMs?: number;
    maxBytes?: number;
    maxRequests?: number;
    maxTotalBytes?: number;
    maxRedirects?: number;
    responseType?: 'json' | 'text' | 'arrayBuffer';
  },
) => Promise<any>;

function stripIpv6Brackets(host: string): string {
  return host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;
}

export function isPrivateIp(ip: string): boolean {
  if (!ip) return true;
  const cleaned = stripIpv6Brackets(ip.trim());
  const zoneIdx = cleaned.indexOf('%');
  const bare = zoneIdx >= 0 ? cleaned.slice(0, zoneIdx) : cleaned;
  if (!isIP(bare)) return true;
  try {
    let parsed = ipaddr.parse(bare);
    if (parsed.kind() === 'ipv6') {
      const v6 = parsed as ipaddr.IPv6;
      if (v6.isIPv4MappedAddress()) {
        parsed = v6.toIPv4Address();
      } else {
        const parts = v6.parts;
        // IPv4-compatible (::/96, excluding :: and ::1 already non-unicast)
        if (
          parts[0] === 0 &&
          parts[1] === 0 &&
          parts[2] === 0 &&
          parts[3] === 0 &&
          parts[4] === 0 &&
          parts[5] === 0
        ) {
          return true;
        }
        // NAT64 well-known prefix 64:ff9b::/96 & local-use 64:ff9b:1::/48
        if (parts[0] === 0x0064 && parts[1] === 0xff9b) {
          return true;
        }
        // Deprecated site-local fec0::/10
        if ((parts[0]! & 0xffc0) === 0xfec0) {
          return true;
        }
        const range = v6.range();
        return range !== 'unicast';
      }
    }
    const v4 = parsed as ipaddr.IPv4;
    const range = v4.range();
    return range !== 'unicast';
  } catch {
    return true;
  }
}

export function createSafeDispatcher(config?: {
  isBlockedIp?: (ip: string) => boolean;
  lookupFn?: typeof dnsLookup;
}): UndiciAgent {
  const isBlockedIp = config?.isBlockedIp ?? isPrivateIp;
  const lookupFn = config?.lookupFn ?? dnsLookup;
  return new UndiciAgent({
    connect: {
      lookup(hostname: string, options: any, callback: any) {
        const cb = typeof options === 'function' ? options : callback;
        const opts =
          typeof options === 'object' && options !== null
            ? { ...options, all: true, verbatim: true }
            : typeof options === 'number'
              ? { family: options, all: true, verbatim: true }
              : { all: true, verbatim: true };
        const returnAll = typeof options === 'object' && options !== null && Boolean(options.all);
        lookupFn(hostname, opts as any, (err: any, addresses: any) => {
          if (err) return cb(err);
          const list = Array.isArray(addresses) ? addresses : [addresses];
          if (list.length === 0) {
            return cb(new Error(`DNS lookup returned no addresses for ${hostname}`));
          }
          for (const entry of list) {
            const addr = typeof entry === 'string' ? entry : entry?.address;
            if (!addr || isBlockedIp(addr)) {
              return cb(new Error('Private IP targets are not allowed'));
            }
          }
          if (returnAll) {
            return cb(null, list);
          }
          const first = list[0];
          return cb(null, first.address, first.family);
        });
      },
    },
  });
}

let sharedSafeDispatcher: UndiciAgent | null = null;
function getSafeDispatcher(): UndiciAgent {
  if (!sharedSafeDispatcher) {
    sharedSafeDispatcher = createSafeDispatcher();
  }
  return sharedSafeDispatcher;
}

function clampPositiveCap(requested: unknown, maxCap: number): number {
  if (requested === undefined || requested === null) return maxCap;
  const num = Number(requested);
  if (!Number.isFinite(num) || num <= 0) return maxCap;
  return Math.min(num, maxCap);
}

function clampNonNegativeCap(requested: unknown, maxCap: number): number {
  if (requested === undefined || requested === null) return maxCap;
  const num = Number(requested);
  if (!Number.isFinite(num) || num < 0) return maxCap;
  return Math.min(Math.floor(num), maxCap);
}

function stripSensitiveRedirectHeaders(
  headers: Record<string, string>,
): Record<string, string> {
  const next: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) {
    const lower = k.toLowerCase();
    if (
      lower === 'authorization' ||
      lower === 'cookie' ||
      lower === 'proxy-authorization'
    ) {
      continue;
    }
    next[k] = v;
  }
  return next;
}

function stripBodyHeaders(headers: Record<string, string>): Record<string, string> {
  const next: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) {
    const lower = k.toLowerCase();
    if (lower === 'content-length' || lower === 'content-type') continue;
    next[k] = v;
  }
  return next;
}

function buildUrl(input: string, query?: Record<string, any>): string {
  const u = new URL(input);
  if (query && typeof query === 'object') {
    for (const [k, v] of Object.entries(query)) {
      if (v === undefined || v === null) continue;
      u.searchParams.set(k, typeof v === 'string' ? v : JSON.stringify(v));
    }
  }
  return u.toString();
}

async function assertNetworkAllowed(
  url: URL,
  allowPrivateIp?: boolean,
  lookupAddresses: typeof lookup = lookup,
) {
  const protocol = url.protocol.toLowerCase();
  if (protocol !== 'http:' && protocol !== 'https:') {
    throw new Error(`Protocol "${protocol}" is not allowed`);
  }

  const rawHostname = url.hostname;
  if (!rawHostname) throw new Error('Invalid URL hostname');
  const hostname = stripIpv6Brackets(rawHostname).toLowerCase();

  if (hostname === 'localhost' || hostname.endsWith('.localhost')) {
    if (!allowPrivateIp)
      throw new Error('Private/localhost targets are not allowed');
    return;
  }

  const ipLiteral = isIP(hostname) ? hostname : null;
  if (ipLiteral) {
    if (!allowPrivateIp && isPrivateIp(ipLiteral)) {
      throw new Error('Private IP targets are not allowed');
    }
    return;
  }

  if (allowPrivateIp) return;

  const results = await lookupAddresses(hostname, { all: true, verbatim: true });
  for (const r of results) {
    if (isPrivateIp(r.address)) {
      throw new Error('Private IP targets are not allowed');
    }
  }
}

async function readBodyWithLimit(
  res: any,
  maxBytes: number,
): Promise<ArrayBuffer> {
  const body = res.body;
  if (!body || typeof body.getReader !== 'function') {
    const ab = await res.arrayBuffer();
    if (ab.byteLength > maxBytes) {
      throw new Error(`Response too large (>${maxBytes} bytes)`);
    }
    return ab;
  }

  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      const chunk = value as Uint8Array;
      total += chunk.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new Error(`Response too large (>${maxBytes} bytes)`);
      }
      chunks.push(chunk);
    }
  } finally {
    reader.releaseLock?.();
  }

  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return merged.buffer;
}

export function createFetchHelper(defaults?: {
  timeoutMs?: number;
  maxBytes?: number;
  maxRequests?: number;
  maxTotalBytes?: number;
  maxRedirects?: number;
  allowPrivateIp?: boolean;
  fetchImpl?: (input: string, init?: any) => Promise<any>;
  dispatcher?: UndiciAgent;
  lookupAddresses?: typeof lookup;
}): FetchHelper {
  const defaultTimeoutMs = defaults?.timeoutMs ?? 8000;
  const defaultMaxBytes = defaults?.maxBytes ?? 1024 * 1024;
  const defaultMaxRequests = defaults?.maxRequests ?? 10;
  const defaultMaxTotalBytes = defaults?.maxTotalBytes ?? 2 * 1024 * 1024;
  const defaultMaxRedirects = defaults?.maxRedirects ?? 3;
  const defaultAllowPrivateIp = defaults?.allowPrivateIp ?? false;
  const fetchImpl =
    defaults?.fetchImpl ??
    (undiciFetch as unknown as (input: string, init?: any) => Promise<any>);
  const lookupAddresses = defaults?.lookupAddresses ?? lookup;
  let requestCount = 0;
  let totalBytes = 0;

  return async (url: string, options) => {
    const maxRequests = clampPositiveCap(options?.maxRequests, defaultMaxRequests);
    const maxTotalBytes = clampPositiveCap(
      options?.maxTotalBytes,
      defaultMaxTotalBytes,
    );
    const maxRedirects = clampNonNegativeCap(
      options?.maxRedirects,
      defaultMaxRedirects,
    );
    if (requestCount + 1 > maxRequests) {
      throw new Error(`Fetch request limit exceeded (${maxRequests})`);
    }
    requestCount += 1;

    const timeoutMs = clampPositiveCap(options?.timeoutMs, defaultTimeoutMs);
    const maxBytes = clampPositiveCap(options?.maxBytes, defaultMaxBytes);
    const responseType = options?.responseType ?? 'json';

    const controller = new AbortController();
    const taskSignal = getIoAbortSignal();
    if (taskSignal?.aborted) {
      throw new Error('Operation aborted');
    }
    const abortFromTask = () => controller.abort();
    taskSignal?.addEventListener('abort', abortFromTask, { once: true });
    const timer = setTimeout(() => controller.abort(), timeoutMs);

    let currentBody: any = options?.body;
    let currentHeaders: Record<string, string> = { ...(options?.headers || {}) };
    if (currentBody !== undefined && currentBody !== null) {
      if (
        typeof currentBody === 'string' ||
        currentBody instanceof ArrayBuffer ||
        ArrayBuffer.isView(currentBody)
      ) {
      } else {
        currentHeaders['content-type'] =
          currentHeaders['content-type'] || 'application/json';
        currentBody = JSON.stringify(currentBody);
      }
    }

    let currentMethod = (
      options?.method || (currentBody !== undefined ? 'POST' : 'GET')
    ).toUpperCase();

    const fetchOnce = async (
      finalUrl: string,
      method: string,
      headers: Record<string, string>,
      body: any,
    ) => {
      const u = new URL(finalUrl);
      await assertNetworkAllowed(u, defaultAllowPrivateIp, lookupAddresses);
      const dispatcher =
        defaults?.dispatcher ??
        (!defaultAllowPrivateIp ? getSafeDispatcher() : undefined);
      try {
        return await fetchImpl(finalUrl, {
          method,
          headers,
          body,
          signal: controller.signal,
          redirect: 'manual',
          ...(dispatcher ? { dispatcher } : {}),
        });
      } catch (error: any) {
        const causeMsg = error?.cause?.message;
        if (
          typeof causeMsg === 'string' &&
          (causeMsg.includes('Private IP targets are not allowed') ||
            causeMsg.startsWith('DNS lookup returned no addresses'))
        ) {
          throw error.cause;
        }
        throw error;
      }
    };

    try {
      let finalUrl = buildUrl(url, options?.query);
      let res = await fetchOnce(
        finalUrl,
        currentMethod,
        currentHeaders,
        currentBody,
      );

      let redirects = 0;
      while (res.status >= 300 && res.status < 400) {
        if (redirects + 1 > maxRedirects) {
          throw new Error(`Too many redirects (${maxRedirects})`);
        }
        const location = res.headers?.get?.('location') || '';
        if (!location) {
          throw new Error(`Redirect with no location (${res.status})`);
        }
        const prevOrigin = new URL(finalUrl).origin;
        const nextParsed = new URL(location, finalUrl);
        if (nextParsed.origin !== prevOrigin) {
          currentHeaders = stripSensitiveRedirectHeaders(currentHeaders);
        }
        if (
          (res.status === 301 || res.status === 302 || res.status === 303) &&
          currentMethod !== 'GET' &&
          currentMethod !== 'HEAD'
        ) {
          currentMethod = 'GET';
          currentBody = undefined;
          currentHeaders = stripBodyHeaders(currentHeaders);
        }
        redirects += 1;
        finalUrl = nextParsed.toString();
        res = await fetchOnce(
          finalUrl,
          currentMethod,
          currentHeaders,
          currentBody,
        );
      }

      const remainingTotalBytes = Math.max(0, maxTotalBytes - totalBytes);
      const effectiveMaxBytes = Math.min(maxBytes, remainingTotalBytes);
      const contentLength = Number(res.headers?.get?.('content-length') || 0);
      if (contentLength && contentLength > maxBytes) {
        throw new Error(`Response too large (${contentLength} bytes)`);
      }
      if (contentLength && contentLength > remainingTotalBytes) {
        throw new Error(
          `Fetch total bytes limit exceeded (${maxTotalBytes} bytes)`,
        );
      }

      const ab = await readBodyWithLimit(res, effectiveMaxBytes);
      totalBytes += ab.byteLength;
      if (totalBytes > maxTotalBytes) {
        throw new Error(
          `Fetch total bytes limit exceeded (${maxTotalBytes} bytes)`,
        );
      }

      if (!res.ok) {
        const text = new TextDecoder().decode(new Uint8Array(ab));
        throw new Error(
          `Fetch failed with ${res.status}: ${text.substring(0, 500)}`,
        );
      }

      if (responseType === 'arrayBuffer') return ab;
      const text = new TextDecoder().decode(new Uint8Array(ab));
      if (responseType === 'text') return text;
      return text ? JSON.parse(text) : null;
    } finally {
      taskSignal?.removeEventListener('abort', abortFromTask);
      clearTimeout(timer);
    }
  };
}
