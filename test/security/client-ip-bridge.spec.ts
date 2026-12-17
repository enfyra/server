import { createHmac } from 'node:crypto';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { readForwardedClientContext } from '../../src/shared/utils/client-context.util';
import { resolveClientIpFromRequest } from '../../src/shared/utils/client-ip.util';

const visitor = '198.51.100.20';
const bridge = '203.0.113.90';
const TEST_SECRET = 'test-client-context-secret-0123456789';
const HMAC_DOMAIN = 'enfyra-client-context:v1:';

const encodeUnsigned = (
  value: unknown = { version: 1, peerIp: visitor, headers: {} },
) => Buffer.from(JSON.stringify(value)).toString('base64url');

const signPayload = (payload: string, secret = TEST_SECRET) => {
  const signature = createHmac('sha256', secret)
    .update(HMAC_DOMAIN)
    .update(payload)
    .digest('base64url');
  return `${payload}.${signature}`;
};

const encode = (
  peerIp: string,
  headers: Record<string, unknown> = {},
  secret = TEST_SECRET,
) => signPayload(encodeUnsigned({ version: 1, peerIp, headers }), secret);

const request = (
  peer: string,
  context: unknown,
  headers: Record<string, unknown> = {},
) => ({
  socket: { remoteAddress: peer },
  headers: { ...headers, 'x-enfyra-client-context': context },
});

describe('Original client context forwarded by Nuxt', () => {
  const previousSecret = process.env.ENFYRA_CLIENT_CONTEXT_SECRET;

  beforeEach(() => {
    process.env.ENFYRA_CLIENT_CONTEXT_SECRET = TEST_SECRET;
  });

  afterEach(() => {
    if (previousSecret === undefined) {
      delete process.env.ENFYRA_CLIENT_CONTEXT_SECRET;
    } else {
      process.env.ENFYRA_CLIENT_CONTEXT_SECRET = previousSecret;
    }
  });

  it('uses the original public client through a public bridge', () => {
    expect(resolveClientIpFromRequest(request(bridge, encode(visitor)))).toBe(
      visitor,
    );
  });

  it('does not let second-hop Cloudflare replace the original client', () => {
    expect(
      resolveClientIpFromRequest(
        request('173.245.48.1', encode(visitor), {
          'cf-connecting-ip': bridge,
          'x-forwarded-for': `${visitor}, ${bridge}`,
        }),
      ),
    ).toBe(visitor);
  });

  it('resolves the original Cloudflare and private proxy chain independently', () => {
    const context = encode('172.18.0.2', {
      'cf-connecting-ip': visitor,
      'x-forwarded-for': `${visitor}, 173.245.48.1`,
    });
    expect(resolveClientIpFromRequest(request(bridge, context))).toBe(visitor);
  });

  it('normalizes original IPv6 with pseudo IPv4 without reading second-hop headers', () => {
    expect(
      resolveClientIpFromRequest(
        request(
          bridge,
          encode('2a06:98c1::1', {
            'cf-connecting-ip': '240.1.2.3',
            'cf-connecting-ipv6': '2001:0DB8::5',
          }),
        ),
      ),
    ).toBe('2001:db8::5');
  });

  it('still ignores a forged XFF supplied to a public Nuxt ingress', () => {
    expect(
      resolveClientIpFromRequest(
        request(
          bridge,
          encode(visitor, {
            'x-forwarded-for': '1.1.1.1',
            'cf-connecting-ip': '1.1.1.1',
          }),
        ),
      ),
    ).toBe(visitor);
  });

  it('does not recursively consume a nested client context', () => {
    expect(
      resolveClientIpFromRequest(
        request(
          bridge,
          encode(visitor, {
            'x-enfyra-client-context': encode('1.1.1.1'),
          }),
        ),
      ),
    ).toBe(visitor);
  });

  it.each([
    undefined,
    '',
    'not-json',
    'not-json.' + 'a'.repeat(43),
    [],
    ['abc', 'def'],
    `${'a'.repeat(12244)}.${'b'.repeat(43)}`,
    signPayload(encodeUnsigned({ version: 2, peerIp: visitor, headers: {} })),
    encode('not-an-ip'),
    signPayload(encodeUnsigned({ version: 1, peerIp: visitor, headers: [] })),
    encode(visitor, { 'x-forwarded-for': { invalid: true } }),
  ])('falls back to actual transport for malformed context %#', (context) => {
    expect(resolveClientIpFromRequest(request(bridge, context))).toBe(bridge);
  });

  it('keeps direct requests on their actual peer when no context exists', () => {
    expect(
      resolveClientIpFromRequest({
        socket: { remoteAddress: visitor },
        headers: { 'x-forwarded-for': '1.1.1.1' },
      }),
    ).toBe(visitor);
  });

  it.each([undefined, '', '   '])(
    'ignores signed and unsigned contexts when ENFYRA_CLIENT_CONTEXT_SECRET is %j',
    (secret) => {
      if (secret === undefined) {
        delete process.env.ENFYRA_CLIENT_CONTEXT_SECRET;
      } else {
        process.env.ENFYRA_CLIENT_CONTEXT_SECRET = secret;
      }
      expect(
        resolveClientIpFromRequest(request(bridge, encode(visitor))),
      ).toBe(bridge);
      expect(
        resolveClientIpFromRequest(request(bridge, encodeUnsigned())),
      ).toBe(bridge);
    },
  );

  it('rejects unsigned, tampered, wrong-secret, and malformed-signature envelopes', () => {
    const valid = encode(visitor, { 'x-forwarded-for': visitor });
    const [payload, sig] = valid.split('.');
    const flippedLastChar = sig!.endsWith('A') ? 'B' : 'A';
    const tamperedSig = `${sig!.slice(0, -1)}${flippedLastChar}`;
    const tamperedPayload = `${payload!.slice(0, -1)}${payload!.endsWith('A') ? 'B' : 'A'}`;

    expect(
      resolveClientIpFromRequest(request(bridge, encodeUnsigned())),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(
        request(bridge, encode(visitor, {}, 'wrong-secret-0123456789')),
      ),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(request(bridge, `${tamperedPayload}.${sig}`)),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(request(bridge, `${payload}.${tamperedSig}`)),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(
        request(bridge, `${payload}.${sig!.slice(0, 42)}`),
      ),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(request(bridge, `${payload}.${sig}A`)),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(request(bridge, `${payload}.${sig}.extra`)),
    ).toBe(bridge);
    expect(
      resolveClientIpFromRequest(
        request(bridge, `${payload}.${sig!.slice(0, 42)}$`),
      ),
    ).toBe(bridge);
  });

  it('verifies an explicit secret argument matching eApp wire format', () => {
    delete process.env.ENFYRA_CLIENT_CONTEXT_SECRET;
    const explicitSecret = 'explicit-bridge-secret-0123456789';
    const wire = encode(
      visitor,
      {
        'cf-connecting-ip': visitor,
        origin: 'https://admin.example.test',
      },
      explicitSecret,
    );
    const req = request(bridge, wire);

    expect(readForwardedClientContext(req)).toBeNull();
    expect(readForwardedClientContext(req, 'other-secret')).toBeNull();
    expect(readForwardedClientContext(req, explicitSecret)).toEqual({
      version: 1,
      peerIp: visitor,
      headers: {
        'cf-connecting-ip': visitor,
        origin: 'https://admin.example.test',
      },
    });
  });
});
