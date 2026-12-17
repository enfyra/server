import { createHmac, timingSafeEqual } from 'node:crypto';
import type {
  ClientIpRequest,
  ForwardedClientContext,
} from '../types/client-ip.types';
import { normalizeIpAddress } from './ip-address.util';

const CLIENT_CONTEXT_HMAC_DOMAIN = 'enfyra-client-context:v1:';
const BASE64URL_PATTERN = /^[A-Za-z0-9_-]+$/;
const SIGNATURE_LENGTH = 43;

const CONTEXT_HEADERS = new Set([
  'x-forwarded-for',
  'forwarded',
  'x-real-ip',
  'cf-connecting-ip',
  'cf-connecting-ipv6',
  'host',
  'x-forwarded-host',
  'x-forwarded-proto',
  'x-forwarded-port',
  'origin',
  'referer',
  'user-agent',
]);

export function readForwardedClientContext(
  req: ClientIpRequest,
  secret?: string,
): ForwardedClientContext | null {
  const encoded = req.headers?.['x-enfyra-client-context'];
  if (typeof encoded !== 'string' || encoded.length > 12288) return null;
  const dotIndex = encoded.indexOf('.');
  if (dotIndex <= 0 || dotIndex !== encoded.lastIndexOf('.')) return null;
  const payload = encoded.slice(0, dotIndex);
  const signature = encoded.slice(dotIndex + 1);
  if (
    signature.length !== SIGNATURE_LENGTH ||
    !BASE64URL_PATTERN.test(payload) ||
    !BASE64URL_PATTERN.test(signature)
  ) {
    return null;
  }

  const signingSecret = (
    secret ?? process.env.ENFYRA_CLIENT_CONTEXT_SECRET
  )?.trim();
  if (!signingSecret) return null;

  const expected = createHmac('sha256', signingSecret)
    .update(CLIENT_CONTEXT_HMAC_DOMAIN)
    .update(payload)
    .digest('base64url');
  if (
    expected.length !== signature.length ||
    !timingSafeEqual(
      Buffer.from(signature, 'ascii'),
      Buffer.from(expected, 'ascii'),
    )
  ) {
    return null;
  }

  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  const data = value as Record<string, unknown>;
  const peerIp = normalizeIpAddress(data.peerIp);
  if (data.version !== 1 || !peerIp) return null;
  if (
    !data.headers ||
    typeof data.headers !== 'object' ||
    Array.isArray(data.headers)
  ) {
    return null;
  }
  const headers: Record<string, string | string[]> = {};
  for (const [name, header] of Object.entries(data.headers)) {
    if (!CONTEXT_HEADERS.has(name)) continue;
    if (
      typeof header !== 'string' &&
      !(
        Array.isArray(header) &&
        header.every((item) => typeof item === 'string')
      )
    ) {
      return null;
    }
    headers[name] = header;
  }
  return { version: 1, peerIp, headers };
}
