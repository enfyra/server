import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { exportJWK, generateKeyPair, SignJWT, type JWK, type KeyLike } from 'jose';
import { OAuthService } from '../../src/domain/auth';
import {
  resetGoogleJwksCacheForTesting,
  verifyGoogleIdToken,
} from '../../src/domain/auth/utils/google-id-token.util';
import { DatabaseConfigService } from '../../src/shared/services';

const originalFetch = globalThis.fetch;

type TestKeyPair = {
  kid: string;
  privateKey: KeyLike;
  publicJwk: JWK;
};

let primaryKey: TestKeyPair;
let secondaryKey: TestKeyPair;
let rogueKey: TestKeyPair;

async function makeRsaKey(kid: string): Promise<TestKeyPair> {
  const { privateKey, publicKey } = await generateKeyPair('RS256');
  const publicJwk = await exportJWK(publicKey);
  publicJwk.kid = kid;
  publicJwk.use = 'sig';
  publicJwk.alg = 'RS256';
  return { kid, privateKey, publicJwk };
}

async function signGoogleIdToken(
  key: TestKeyPair,
  overrides: Record<string, unknown> = {},
  options: { expOffsetSec?: number; omitExp?: boolean } = {},
): Promise<string> {
  const nowSec = Math.floor(Date.now() / 1000);
  const claims: Record<string, unknown> = {
    iss: 'https://accounts.google.com',
    aud: 'google-web-client-id.apps.googleusercontent.com',
    sub: 'google-sub-12345',
    email: 'native@example.com',
    email_verified: true,
    name: 'Native User',
    given_name: 'Native',
    family_name: 'User',
    picture: 'https://example.com/native.png',
    locale: 'vi',
    hd: 'example.com',
    azp: 'google-android-client-id.apps.googleusercontent.com',
    ...overrides,
  };

  const builder = new SignJWT(claims)
    .setProtectedHeader({ alg: 'RS256', kid: key.kid, typ: 'JWT' })
    .setIssuedAt(nowSec);

  if (!options.omitExp) {
    builder.setExpirationTime(nowSec + (options.expOffsetSec ?? 3600));
  }

  return builder.sign(key.privateKey);
}

function createJwksResponse(keys: JWK[], cacheControl = 'public, max-age=300') {
  return {
    ok: true,
    headers: new Headers({ 'cache-control': cacheControl }),
    json: async () => ({ keys }),
  } as unknown as Response;
}

type ServiceHarnessOptions = {
  existingAccount?: any;
  existingUser?: any;
  config?: any;
  scriptError?: Error;
};

function createServiceHarness(options: ServiceHarnessOptions = {}) {
  const events: string[] = [];
  let transactionActive = false;
  const ctx: any = {
    $data: undefined,
    $repos: {},
    $user: null,
  };
  ctx.$transaction = {
    run: vi.fn(async (callback: () => Promise<unknown>) => {
      events.push('transaction:begin');
      transactionActive = true;
      try {
        const result = await callback();
        events.push('transaction:commit');
        return result;
      } catch (error) {
        events.push('transaction:rollback');
        throw error;
      } finally {
        transactionActive = false;
      }
    }),
  };

  const findOne = vi.fn(async ({ table }: { table: string }) => {
    events.push(`find:${table}:${transactionActive}`);
    if (table === 'enfyra_oauth_account') {
      return options.existingAccount ?? null;
    }
    if (table === 'enfyra_user') {
      if (options.existingAccount) {
        return (
          options.existingUser ?? {
            id: 'user-existing',
            email: 'native@example.com',
          }
        );
      }
      return options.existingUser ?? null;
    }
    return null;
  });
  const insert = vi.fn(async (table: string, data: Record<string, unknown>) => {
    events.push(`insert:${table}:${transactionActive}`);
    if (table === 'enfyra_user') return { ...data, id: data.id };
    if (table === 'enfyra_oauth_account') return { ...data, id: 1 };
    if (table === 'enfyra_session') return { ...data, id: 'session-native-1' };
    return data;
  });
  const update = vi.fn(async (table: string) => {
    events.push(`update:${table}:${transactionActive}`);
    return {};
  });
  const run = vi.fn(async (_code: string, executionContext: any) => {
    events.push(
      `script:${executionContext.$data.oauth.event}:${transactionActive}`,
    );
    if (options.scriptError) throw options.scriptError;
    return undefined;
  });
  const queryBuilderService = {
    findOne,
    insert,
    update,
    isMongoDb: vi.fn().mockReturnValue(false),
  };
  const resolvedConfig =
    'config' in options
      ? options.config
      : {
          id: 1,
          provider: 'google',
          clientId: 'google-web-client-id.apps.googleusercontent.com',
          clientSecret: 'client-secret',
          redirectUri: 'https://api.example.com/auth/google/callback',
          autoSetCookies: true,
          sourceCode: 'return undefined;',
          compiledCode: 'return undefined;',
          scriptLanguage: 'typescript',
          isEnabled: true,
        };

  const service = new OAuthService({
    queryBuilderService: queryBuilderService as any,
    runtimeRegistryService: {
      getOauthConfigByProvider: vi.fn().mockReturnValue(resolvedConfig),
    } as any,
    envService: {
      get: vi.fn((key: string) => {
        if (key === 'SECRET_KEY') return 'test-secret';
        if (key === 'ACCESS_TOKEN_EXP') return '1h';
        if (key === 'REFRESH_TOKEN_REMEMBER_EXP') return '1d';
        return undefined;
      }),
    } as any,
    cacheService: undefined as any,
    executorEngineService: { run } as any,
    dynamicContextFactory: {
      createBase: vi.fn().mockReturnValue(ctx),
    } as any,
    repoRegistryService: {
      createReposProxy: vi.fn().mockReturnValue({}),
    } as any,
  });

  return { ctx, events, findOne, insert, run, service, update };
}

beforeAll(async () => {
  primaryKey = await makeRsaKey('google-key-1');
  secondaryKey = await makeRsaKey('google-key-2');
  rogueKey = await makeRsaKey('google-key-1');
});

describe('verifyGoogleIdToken', () => {
  beforeEach(() => {
    resetGoogleJwksCacheForTesting();
  });

  afterEach(() => {
    resetGoogleJwksCacheForTesting();
    globalThis.fetch = originalFetch;
  });

  it('verifies a valid RS256 Google ID token and maps canonical profile + claims', async () => {
    const idToken = await signGoogleIdToken(primaryKey, { nonce: 'nonce-abc' });
    const fetcher = vi.fn(async () =>
      createJwksResponse([primaryKey.publicJwk]),
    );

    const verified = await verifyGoogleIdToken(idToken, {
      expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
      expectedNonce: 'nonce-abc',
      fetcher: fetcher as any,
    });

    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(verified.userInfo).toEqual({
      profile: {
        providerUserId: 'google-sub-12345',
        email: 'native@example.com',
        emailVerified: true,
        name: 'Native User',
        givenName: 'Native',
        familyName: 'User',
        username: null,
        avatarUrl: 'https://example.com/native.png',
        profileUrl: null,
        locale: 'vi',
      },
      claims: expect.objectContaining({
        hd: 'example.com',
        azp: 'google-android-client-id.apps.googleusercontent.com',
        nonce: 'nonce-abc',
      }),
    });
  });

  it('caches JWKS across requests and refreshes after cooldown when Google rotates kid', async () => {
    const token1 = await signGoogleIdToken(primaryKey);
    const token2 = await signGoogleIdToken(secondaryKey);
    const fetcher = vi
      .fn()
      .mockResolvedValueOnce(createJwksResponse([primaryKey.publicJwk]))
      .mockResolvedValueOnce(
        createJwksResponse([primaryKey.publicJwk, secondaryKey.publicJwk]),
      );

    const t0 = Date.now();
    await verifyGoogleIdToken(token1, {
      expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
      nowMs: t0,
      fetcher: fetcher as any,
    });
    await verifyGoogleIdToken(token1, {
      expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
      nowMs: t0 + 10_000,
      fetcher: fetcher as any,
    });
    expect(fetcher).toHaveBeenCalledTimes(1);

    await expect(
      verifyGoogleIdToken(token2, {
        expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
        nowMs: t0 + 15_000,
        fetcher: fetcher as any,
      }),
    ).rejects.toMatchObject({ statusCode: 401 });
    expect(fetcher).toHaveBeenCalledTimes(1);

    await expect(
      verifyGoogleIdToken(token2, {
        expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
        nowMs: t0 + 35_000,
        fetcher: fetcher as any,
      }),
    ).resolves.toMatchObject({
      userInfo: { profile: { providerUserId: 'google-sub-12345' } },
    });
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it('rejects tampered signature, alg=none, HS256 downgrade, wrong aud, wrong iss, expired token, unverified email, and bad nonce', async () => {
    const fetcher = vi.fn(async () =>
      createJwksResponse([primaryKey.publicJwk]),
    );
    const verify = (idToken: string, expectedNonce?: string) =>
      verifyGoogleIdToken(idToken, {
        expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
        ...(expectedNonce !== undefined ? { expectedNonce } : {}),
        fetcher: fetcher as any,
      });

    const rogueToken = await signGoogleIdToken(rogueKey);
    await expect(verify(rogueToken)).rejects.toMatchObject({ statusCode: 401 });

    const noneHeader = Buffer.from(
      JSON.stringify({ alg: 'none', kid: primaryKey.kid }),
    ).toString('base64url');
    const nonePayload = Buffer.from(
      JSON.stringify({
        iss: 'https://accounts.google.com',
        aud: 'google-web-client-id.apps.googleusercontent.com',
        sub: 'google-sub-12345',
        email: 'native@example.com',
        email_verified: true,
        exp: Math.floor(Date.now() / 1000) + 3600,
      }),
    ).toString('base64url');
    await expect(verify(`${noneHeader}.${nonePayload}.`)).rejects.toMatchObject({
      statusCode: 401,
    });

    const hs256Token = await new SignJWT({
      iss: 'https://accounts.google.com',
      aud: 'google-web-client-id.apps.googleusercontent.com',
      sub: 'google-sub-12345',
      email: 'native@example.com',
      email_verified: true,
    })
      .setProtectedHeader({ alg: 'HS256', kid: primaryKey.kid })
      .setExpirationTime('1h')
      .sign(new TextEncoder().encode('attacker-secret'));
    await expect(verify(hs256Token)).rejects.toMatchObject({ statusCode: 401 });

    const wrongAud = await signGoogleIdToken(primaryKey, {
      aud: 'other-app-client-id.apps.googleusercontent.com',
    });
    await expect(verify(wrongAud)).rejects.toMatchObject({ statusCode: 401 });

    const wrongIss = await signGoogleIdToken(primaryKey, {
      iss: 'https://evil.example.com',
    });
    await expect(verify(wrongIss)).rejects.toMatchObject({ statusCode: 401 });

    const expired = await signGoogleIdToken(primaryKey, {}, { expOffsetSec: -60 });
    await expect(verify(expired)).rejects.toMatchObject({
      statusCode: 401,
      message: 'Google ID token has expired',
    });

    const unverifiedEmail = await signGoogleIdToken(primaryKey, {
      email_verified: false,
    });
    await expect(verify(unverifiedEmail)).rejects.toMatchObject({
      statusCode: 401,
      message: 'Google account email is not verified',
    });

    const stringTrueEmail = await signGoogleIdToken(primaryKey, {
      email_verified: 'true',
    });
    await expect(verify(stringTrueEmail)).rejects.toMatchObject({
      statusCode: 401,
    });

    const noExp = await signGoogleIdToken(primaryKey, {}, { omitExp: true });
    await expect(verify(noExp)).rejects.toMatchObject({ statusCode: 401 });

    const validNoNonce = await signGoogleIdToken(primaryKey);
    await expect(verify(validNoNonce, 'expected-nonce')).rejects.toMatchObject({
      statusCode: 401,
      message: 'Invalid Google ID token nonce',
    });

    const wrongNonce = await signGoogleIdToken(primaryKey, {
      nonce: 'different-nonce',
    });
    await expect(verify(wrongNonce, 'expected-nonce')).rejects.toMatchObject({
      statusCode: 401,
      message: 'Invalid Google ID token nonce',
    });
  });

  it('returns 503 when Google JWKS endpoint fails', async () => {
    const idToken = await signGoogleIdToken(primaryKey);
    const fetcher = vi.fn(async () => ({ ok: false, status: 500 }) as Response);

    await expect(
      verifyGoogleIdToken(idToken, {
        expectedClientId: 'google-web-client-id.apps.googleusercontent.com',
        fetcher: fetcher as any,
      }),
    ).rejects.toMatchObject({ statusCode: 503 });
  });
});

describe('OAuthService.loginWithIdToken', () => {
  beforeEach(() => {
    resetGoogleJwksCacheForTesting();
    DatabaseConfigService.overrideForTesting('postgres');
    globalThis.fetch = vi.fn(async () =>
      createJwksResponse([primaryKey.publicJwk]),
    ) as any;
  });

  afterEach(() => {
    resetGoogleJwksCacheForTesting();
    globalThis.fetch = originalFetch;
    DatabaseConfigService.resetForTesting();
  });

  it('creates a new user, runs the OAuth lifecycle script in one transaction, and returns tokens', async () => {
    const idToken = await signGoogleIdToken(primaryKey, { nonce: 'nonce-1' });
    const harness = createServiceHarness();

    const tokens = await harness.service.loginWithIdToken('google', {
      idToken,
      nonce: 'nonce-1',
    });

    expect(tokens).toEqual(
      expect.objectContaining({
        accessToken: expect.any(String),
        refreshToken: expect.any(String),
        expTime: expect.any(Number),
        loginProvider: 'google',
        sessionId: 'session-native-1',
      }),
    );
    expect(harness.ctx.$data).toEqual({
      oauth: {
        event: 'user_created',
        provider: 'google',
        profile: expect.objectContaining({
          providerUserId: 'google-sub-12345',
          email: 'native@example.com',
          emailVerified: true,
        }),
        claims: expect.objectContaining({
          hd: 'example.com',
          nonce: 'nonce-1',
        }),
        accessToken: '',
        token: expect.objectContaining({
          type: 'id_token',
          scopes: ['openid', 'email', 'profile'],
        }),
      },
    });
    expect(harness.events).toEqual([
      'transaction:begin',
      'find:enfyra_oauth_account:true',
      'find:enfyra_user:true',
      'insert:enfyra_user:true',
      'insert:enfyra_oauth_account:true',
      'script:user_created:true',
      'insert:enfyra_session:true',
      'update:enfyra_session:true',
      'transaction:commit',
    ]);
  });

  it('signs in an existing linked Google account and fires the login lifecycle event', async () => {
    const idToken = await signGoogleIdToken(primaryKey);
    const harness = createServiceHarness({
      existingAccount: {
        id: 7,
        provider: 'google',
        providerUserId: 'google-sub-12345',
        userId: 'user-existing',
      },
    });

    await harness.service.loginWithIdToken('google', { idToken });

    expect(harness.ctx.$data.oauth.event).toBe('login');
    expect(harness.events).toEqual([
      'transaction:begin',
      'find:enfyra_oauth_account:true',
      'find:enfyra_user:true',
      'script:login:true',
      'insert:enfyra_session:true',
      'update:enfyra_session:true',
      'transaction:commit',
    ]);
  });

  it('refuses auto-linking when an unlinked account already exists for the email (409)', async () => {
    const idToken = await signGoogleIdToken(primaryKey);
    const harness = createServiceHarness({
      existingUser: { id: 'user-password', email: 'native@example.com' },
    });

    await expect(
      harness.service.loginWithIdToken('google', { idToken }),
    ).rejects.toMatchObject({ statusCode: 409 });
    expect(harness.run).not.toHaveBeenCalled();
  });

  it('rolls back user creation if the OAuth lifecycle script throws', async () => {
    const idToken = await signGoogleIdToken(primaryKey);
    const harness = createServiceHarness({
      scriptError: new Error('Role assignment failed'),
    });

    await expect(
      harness.service.loginWithIdToken('google', { idToken }),
    ).rejects.toThrow('Role assignment failed');
    expect(harness.events).toContain('transaction:rollback');
    expect(harness.events).not.toContain('insert:enfyra_session:true');
  });

  it('rejects unsupported providers, disabled/unconfigured google config, and invalid request payloads', async () => {
    const idToken = await signGoogleIdToken(primaryKey);
    const harness = createServiceHarness();

    await expect(
      harness.service.loginWithIdToken('github', { idToken }),
    ).rejects.toMatchObject({ statusCode: 400 });

    await expect(
      harness.service.loginWithIdToken('google', {
        idToken,
        extraField: 'not-allowed',
      }),
    ).rejects.toMatchObject({ statusCode: 400 });

    const disabledHarness = createServiceHarness({ config: null });
    await expect(
      disabledHarness.service.loginWithIdToken('google', { idToken }),
    ).rejects.toMatchObject({ statusCode: 400 });
  });
});
