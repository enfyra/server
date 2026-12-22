import type { Express, Response } from 'express';
import type { AwilixContainer } from 'awilix';
import type { Cradle } from '../../container';
import { createHmac, timingSafeEqual } from 'crypto';
import { BadRequestException } from '../../domain/exceptions';
import type { OAuthConfig } from '../../engines/cache/services/oauth-config-cache-builder.service';
import {
  createOAuthRedirectValidator,
  parseOAuthRedirectUrl,
} from '../../domain/auth/utils/oauth-redirect.util';

type OAuthStatePayload = {
  provider?: string;
  redirect: string;
  cookieBridgePrefix?: string;
  clientState?: string;
  ts: number;
};

const MAX_OAUTH_CLIENT_STATE_LENGTH = 4096;

export function registerOAuthRoutes(
  app: Express,
  container: AwilixContainer<Cradle>,
) {
  app.get('/auth/providers', async (req: any, res: Response) => {
    const runtimeRegistry =
      req.scope?.cradle?.runtimeRegistryService ??
      container.cradle.runtimeRegistryService;

    const providers = runtimeRegistry
      .getOauthProviders()
      .filter(
        (provider: string): provider is 'google' | 'facebook' | 'github' =>
          VALID_OAUTH_PROVIDERS.includes(provider as any),
      )
      .sort(
        (
          a: 'google' | 'facebook' | 'github',
          b: 'google' | 'facebook' | 'github',
        ) =>
          VALID_OAUTH_PROVIDERS.indexOf(a) - VALID_OAUTH_PROVIDERS.indexOf(b),
      )
      .map((provider: 'google' | 'facebook' | 'github') => ({ provider }));

    return res.json({ data: providers });
  });

  app.get('/auth/:provider', async (req: any, res: Response) => {
    const oauthService =
      req.scope?.cradle?.oauthService ?? container.cradle.oauthService;
    const runtimeRegistry =
      req.scope?.cradle?.runtimeRegistryService ??
      container.cradle.runtimeRegistryService;
    const configService =
      req.scope?.cradle?.configService ?? container.cradle.configService;

    const provider = req.params.provider;
    const redirectUrl = req.query.redirect as string;
    const cookieBridgePrefixValue = req.query.cookieBridgePrefix;
    const clientState = normalizeClientState(req.query.state);
    let cookieBridgePrefix: string | undefined;

    if (!VALID_OAUTH_PROVIDERS.includes(provider as any)) {
      throw new BadRequestException(`Invalid OAuth provider: ${provider}`);
    }

    if (!redirectUrl) {
      throw new BadRequestException('Redirect URL is required');
    }

    parseOAuthRedirectUrl(redirectUrl);
    if (cookieBridgePrefixValue !== undefined) {
      cookieBridgePrefix = normalizeCookieBridgePrefix(cookieBridgePrefixValue);
    }

    const config = runtimeRegistry.getOauthConfigByProvider(provider as any);
    if (!config) {
      throw new BadRequestException(
        `OAuth provider '${provider}' is not configured`,
      );
    }

    const queryBuilder =
      req.scope?.cradle?.queryBuilderService ??
      container.cradle.queryBuilderService;
    const validateRedirect = await createOAuthRedirectValidator(queryBuilder, [
      parseOAuthRedirectUrl(config.redirectUri).origin,
    ]);
    const validatedRedirect = validateRedirect(redirectUrl);
    if (!config.autoSetCookies) {
      validateRedirect(
        getValidatedAppCallbackUrl(config.appCallbackUrl).toString(),
      );
    }

    const payload = JSON.stringify({
      provider,
      redirect: validatedRedirect,
      ...(cookieBridgePrefix === undefined ? {} : { cookieBridgePrefix }),
      ...(clientState === undefined ? {} : { clientState }),
      ts: Date.now(),
    } satisfies OAuthStatePayload);
    const sig = signState(payload, configService);
    const state = Buffer.from(JSON.stringify({ p: payload, s: sig })).toString(
      'base64url',
    );
    const authUrl = await oauthService.getAuthorizationUrl(
      provider as any,
      state,
    );
    return res.redirect(authUrl);
  });

  app.get('/auth/:provider/callback', async (req: any, res: Response) => {
    const oauthService =
      req.scope?.cradle?.oauthService ?? container.cradle.oauthService;
    const runtimeRegistry =
      req.scope?.cradle?.runtimeRegistryService ??
      container.cradle.runtimeRegistryService;
    const oauthExchangeCodeService =
      req.scope?.cradle?.oauthExchangeCodeService ??
      container.cradle.oauthExchangeCodeService;
    const configService =
      req.scope?.cradle?.configService ?? container.cradle.configService;

    const provider = req.params.provider;
    const code = req.query.code as string;
    const state = req.query.state as string;
    const error = req.query.error as string;
    const errorDescription = req.query.error_description as string;

    const config = runtimeRegistry.getOauthConfigByProvider(provider as any);
    if (!config) {
      throw new BadRequestException(
        `OAuth provider '${provider}' is not configured`,
      );
    }

    const statePayload = parseStatePayload(state, configService);

    if (
      !statePayload ||
      (statePayload.provider !== undefined && statePayload.provider !== provider)
    ) {
      throw new BadRequestException('Invalid or expired state parameter');
    }

    const queryBuilder =
      req.scope?.cradle?.queryBuilderService ??
      container.cradle.queryBuilderService;
    const validateRedirect = await createOAuthRedirectValidator(queryBuilder, [
      parseOAuthRedirectUrl(config.redirectUri).origin,
    ]);
    statePayload.redirect = validateRedirect(statePayload.redirect);
    const callbackUrl =
      error && !config.autoSetCookies
        ? getFallbackCallbackUrl(statePayload, config)
        : getSuccessCallbackUrl(statePayload, config);
    validateRedirect(callbackUrl.toString());

    if (error) {
      const safeRedirect = getSafeRedirectUrl(
        statePayload,
        config,
        errorDescription || error,
      );
      return res.redirect(safeRedirect);
    }

    if (!code) {
      throw new BadRequestException('Authorization code is required');
    }

    try {
      const tokens = await oauthService.handleCallback(provider as any, code);
      const exchangeCode =
        await oauthExchangeCodeService.createCodeForTokens(tokens);
      callbackUrl.searchParams.set('code', exchangeCode);
      callbackUrl.searchParams.set('redirect', statePayload.redirect);
      if (statePayload.clientState !== undefined) {
        callbackUrl.searchParams.set('state', statePayload.clientState);
      }

      return res.redirect(callbackUrl.toString());
    } catch (err: any) {
      const safeRedirect = getSafeRedirectUrl(
        statePayload,
        config,
        err.message || 'OAuth login failed',
      );
      return res.redirect(safeRedirect);
    }
  });

  app.post('/auth/:provider/id-token', async (req: any, res: Response) => {
    const oauthService =
      req.scope?.cradle?.oauthService ?? container.cradle.oauthService;
    const provider = req.params.provider;

    if (!VALID_OAUTH_PROVIDERS.includes(provider as any)) {
      throw new BadRequestException(`Invalid OAuth provider: ${provider}`);
    }

    const tokens = await oauthService.loginWithIdToken(
      provider as any,
      req.body,
    );

    return res.json({
      accessToken: tokens.accessToken,
      refreshToken: tokens.refreshToken,
      expTime: tokens.expTime,
      loginProvider: tokens.loginProvider,
    });
  });
}

const VALID_OAUTH_PROVIDERS = ['google', 'facebook', 'github'] as const;

function signState(payload: string, configService: any): string {
  const secret = (configService.get('SECRET_KEY') as string) || '';
  return createHmac('sha256', secret)
    .update(`oauth-state:v1:${payload}`)
    .digest('hex');
}

function parseStatePayload(
  state: string | undefined,
  configService: any,
): OAuthStatePayload | null {
  if (!state) return null;
  try {
    const outer = JSON.parse(Buffer.from(state, 'base64url').toString());
    if (!outer?.p || !outer?.s) return null;

    const expectedSig = signState(outer.p, configService);
    const actualSig = outer.s;
    if (expectedSig.length !== actualSig.length) return null;
    const equal = timingSafeEqual(
      Buffer.from(expectedSig),
      Buffer.from(actualSig),
    );
    if (!equal) return null;

    const parsed = JSON.parse(outer.p);
    const age = Date.now() - (parsed.ts || 0);
    if (age > 600000) return null;

    if (typeof parsed.redirect !== 'string' || parsed.redirect.length === 0) {
      return null;
    }

    parseOAuthRedirectUrl(parsed.redirect);
    const cookieBridgePrefix =
      parsed.cookieBridgePrefix === undefined
        ? undefined
        : normalizeCookieBridgePrefix(parsed.cookieBridgePrefix);
    const clientState = normalizeClientState(parsed.clientState);

    return {
      ...(typeof parsed.provider === 'string' && parsed.provider.length > 0
        ? { provider: parsed.provider }
        : {}),
      redirect: parsed.redirect,
      ...(cookieBridgePrefix === undefined ? {} : { cookieBridgePrefix }),
      ...(clientState === undefined ? {} : { clientState }),
      ts: parsed.ts || 0,
    };
  } catch {
    return null;
  }
}

function normalizeCookieBridgePrefix(prefix: unknown): string {
  if (typeof prefix !== 'string') {
    throw new BadRequestException('Invalid cookie bridge prefix');
  }

  const trimmed = prefix.trim();
  if (!trimmed || /[?#\\]/.test(trimmed)) {
    throw new BadRequestException('Invalid cookie bridge prefix');
  }

  const stripped = trimmed.replace(/^\/+|\/+$/g, '');
  if (!stripped) {
    throw new BadRequestException('Invalid cookie bridge prefix');
  }

  const segments = stripped.split('/');
  if (
    segments.length > 8 ||
    segments.some(
      (segment) =>
        !segment ||
        segment === '.' ||
        segment === '..' ||
        segment.includes('..') ||
        !/^[A-Za-z0-9._~-]+$/.test(segment),
    )
  ) {
    throw new BadRequestException('Invalid cookie bridge prefix');
  }

  return `/${segments.join('/')}`;
}

function normalizeClientState(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (
    typeof value !== 'string' ||
    value.length > MAX_OAUTH_CLIENT_STATE_LENGTH
  ) {
    throw new BadRequestException(
      'OAuth state must be a string no longer than 4096 characters',
    );
  }
  return value;
}

function getSuccessCallbackUrl(
  statePayload: OAuthStatePayload,
  config: OAuthConfig,
) {
  if (config.autoSetCookies) {
    const redirectUrl = new URL(statePayload.redirect);
    const cookieBridgePrefix = statePayload.cookieBridgePrefix ?? '/api';
    const cookieBridgePath = `${cookieBridgePrefix}/auth/set-cookies`;

    return new URL(cookieBridgePath, redirectUrl.origin);
  }

  return getValidatedAppCallbackUrl(config.appCallbackUrl);
}

function getSafeRedirectUrl(
  statePayload: OAuthStatePayload,
  config: OAuthConfig,
  errorMessage: string,
) {
  const url = config.autoSetCookies
    ? getSuccessCallbackUrl(statePayload, config)
    : getFallbackCallbackUrl(statePayload, config);
  url.searchParams.set('redirect', statePayload.redirect);
  url.searchParams.set('error', errorMessage);
  if (statePayload.clientState !== undefined) {
    url.searchParams.set('state', statePayload.clientState);
  }
  return url.toString();
}

function getValidatedAppCallbackUrl(appCallbackUrl: string | null | undefined) {
  if (!appCallbackUrl) {
    throw new BadRequestException(
      'App callback URL is required when auto cookie handling is disabled',
    );
  }

  try {
    const parsed = new URL(appCallbackUrl);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      throw new Error('Invalid app callback URL protocol');
    }
    return parsed;
  } catch (error) {
    if (error instanceof BadRequestException) {
      throw error;
    }
    throw new BadRequestException(
      'App callback URL must be a valid absolute http(s) URL',
    );
  }
}

function getFallbackCallbackUrl(
  statePayload: OAuthStatePayload,
  config: OAuthConfig,
) {
  try {
    return getValidatedAppCallbackUrl(config.appCallbackUrl);
  } catch {
    return new URL(statePayload.redirect);
  }
}
