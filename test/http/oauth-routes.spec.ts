import { describe, expect, it, vi } from 'vitest';
import { registerOAuthRoutes } from '../../src/http/routes/oauth.routes';

function createHarness() {
  const getHandlers = new Map<string, any>();
  const postHandlers = new Map<string, any>();
  const app = {
    get: (path: string, handler: any) => getHandlers.set(path, handler),
    post: (path: string, handler: any) => postHandlers.set(path, handler),
  };
  const oauthService = {
    getAuthorizationUrl: vi.fn(async (_provider: string, state: string) => {
      return `https://accounts.example/auth?state=${state}`;
    }),
    handleCallback: vi.fn(async () => ({
      accessToken: 'access-token',
      refreshToken: 'refresh-token',
      expTime: 123456,
      loginProvider: 'google',
      sessionId: 'session-id',
    })),
    loginWithIdToken: vi.fn(async () => ({
      accessToken: 'native-access-token',
      refreshToken: 'native-refresh-token',
      expTime: 987654,
      loginProvider: 'google',
      sessionId: 'native-session-id',
    })),
  };
  const oauthExchangeCodeService = {
    createCodeForTokens: vi.fn(async () => 'exchange-code'),
  };
  const runtimeRegistryService = {
    getOauthProviders: vi.fn(() => ['google']),
    getOauthConfigByProvider: vi.fn(() => ({
      clientId: 'client-id',
      clientSecret: 'client-secret',
      redirectUri: 'https://demo.enfyra.io/api/auth/google/callback',
      autoSetCookies: true,
      isEnabled: true,
    })),
  };
  const configService = {
    get: vi.fn(() => 'test-secret'),
  };
  const queryBuilderService = {
    find: vi.fn(async () => ({
      data: [
        { value: 'https://demo.enfyra.io', isEnabled: true },
        { value: 'https://chat.example.com', isEnabled: true },
      ],
    })),
  };
  const cradle = {
    queryBuilderService,
    oauthService,
    oauthExchangeCodeService,
    runtimeRegistryService,
    configService,
  };

  registerOAuthRoutes(app as any, { cradle } as any);

  async function get(path: string, params: Record<string, string>, query: any) {
    const response = {
      location: '',
      redirect: vi.fn((location: string) => {
        response.location = location;
        return response;
      }),
    };
    await getHandlers.get(path)({ params, query, scope: { cradle } }, response);
    return response;
  }

  async function post(path: string, params: Record<string, string>, body: any) {
    const response = {
      body: undefined as any,
      json: vi.fn((payload: any) => {
        response.body = payload;
        return response;
      }),
    };
    await postHandlers.get(path)({ params, body, scope: { cradle } }, response);
    return response;
  }

  return { get, post, oauthService, oauthExchangeCodeService };
}

function getStateFromLocation(location: string) {
  return new URL(location).searchParams.get('state') || '';
}

describe('OAuth routes', () => {
  it('omits absent optional fields from signed state', async () => {
    const { get } = createHarness();
    const start = await get(
      '/auth/:provider',
      { provider: 'google' },
      { redirect: 'https://demo.enfyra.io/chat' },
    );
    const state = getStateFromLocation(start.location);
    const envelope = JSON.parse(Buffer.from(state, 'base64url').toString('utf8'));
    const payload = JSON.parse(envelope.p);

    expect(payload.redirect).toBe('https://demo.enfyra.io/chat');
    expect(Object.hasOwn(payload, 'cookieBridgePrefix')).toBe(false);
    expect(Object.hasOwn(payload, 'clientState')).toBe(false);
  });

  it('defaults auto cookie callback to /api/auth/set-cookies on the redirect origin', async () => {
    const { get } = createHarness();
    const start = await get(
      '/auth/:provider',
      { provider: 'google' },
      { redirect: 'https://demo.enfyra.io/chat' },
    );
    const callback = await get(
      '/auth/:provider/callback',
      { provider: 'google' },
      { code: 'oauth-code', state: getStateFromLocation(start.location) },
    );
    const location = new URL(callback.location);

    expect(`${location.origin}${location.pathname}`).toBe(
      'https://demo.enfyra.io/api/auth/set-cookies',
    );
    expect(location.searchParams.get('redirect')).toBe(
      'https://demo.enfyra.io/chat',
    );
    expect(location.searchParams.get('code')).toBe('exchange-code');
    expect(location.searchParams.has('accessToken')).toBe(false);
    expect(location.searchParams.has('refreshToken')).toBe(false);
    expect(location.searchParams.has('expTime')).toBe(false);
  });

  it.each(['enfyra', '/enfyra', '/enfyra/'])(
    'normalizes cookieBridgePrefix %s for third-app auto cookie callback',
    async (cookieBridgePrefix) => {
      const { get } = createHarness();
      const start = await get(
        '/auth/:provider',
        { provider: 'google' },
        {
          redirect: 'https://chat.example.com/chat',
          cookieBridgePrefix,
        },
      );
      const callback = await get(
        '/auth/:provider/callback',
        { provider: 'google' },
        { code: 'oauth-code', state: getStateFromLocation(start.location) },
      );
      const location = new URL(callback.location);

      expect(`${location.origin}${location.pathname}`).toBe(
        'https://chat.example.com/enfyra/auth/set-cookies',
      );
      expect(location.searchParams.get('redirect')).toBe(
        'https://chat.example.com/chat',
      );
    },
  );

  it('returns custom state unchanged after the cookie bridge callback', async () => {
    const { get } = createHarness();
    const clientState = 'opaque-state+/= referral';
    const start = await get(
      '/auth/:provider',
      { provider: 'google' },
      {
        redirect: 'https://demo.enfyra.io/login',
        state: clientState,
      },
    );
    const callback = await get(
      '/auth/:provider/callback',
      { provider: 'google' },
      { code: 'oauth-code', state: getStateFromLocation(start.location) },
    );

    expect(new URL(callback.location).searchParams.get('state')).toBe(
      clientState,
    );
  });

  it('returns custom state unchanged when the provider denies authorization', async () => {
    const { get } = createHarness();
    const clientState = 'opaque-state+/= referral';
    const start = await get(
      '/auth/:provider',
      { provider: 'google' },
      {
        redirect: 'https://demo.enfyra.io/login',
        state: clientState,
      },
    );
    const callback = await get(
      '/auth/:provider/callback',
      { provider: 'google' },
      {
        error: 'access_denied',
        state: getStateFromLocation(start.location),
      },
    );

    expect(new URL(callback.location).searchParams.get('state')).toBe(
      clientState,
    );
  });

  it('exchanges a native provider ID token and returns auth tokens without sessionId', async () => {
    const { post, oauthService } = createHarness();
    const res = await post(
      '/auth/:provider/id-token',
      { provider: 'google' },
      { idToken: 'header.payload.signature', nonce: 'nonce-123' },
    );

    expect(oauthService.loginWithIdToken).toHaveBeenCalledWith('google', {
      idToken: 'header.payload.signature',
      nonce: 'nonce-123',
    });
    expect(res.body).toEqual({
      accessToken: 'native-access-token',
      refreshToken: 'native-refresh-token',
      expTime: 987654,
      loginProvider: 'google',
    });
    expect(Object.hasOwn(res.body, 'sessionId')).toBe(false);
  });

  it('rejects unknown providers on POST /auth/:provider/id-token', async () => {
    const { post, oauthService } = createHarness();

    await expect(
      post(
        '/auth/:provider/id-token',
        { provider: 'apple' },
        { idToken: 'header.payload.signature' },
      ),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(oauthService.loginWithIdToken).not.toHaveBeenCalled();
  });
});
