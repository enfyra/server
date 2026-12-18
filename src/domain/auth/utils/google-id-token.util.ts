import { timingSafeEqual } from 'crypto';
import {
  createLocalJWKSet,
  decodeProtectedHeader,
  jwtVerify,
  type JSONWebKeySet,
  type JWTPayload,
} from 'jose';
import {
  BadRequestException,
  ServiceUnavailableException,
  UnauthorizedException,
} from '../../../shared/errors';
import type {
  OAuthProfile,
  OAuthProviderUserInfo,
} from '../types/oauth-lifecycle.types';
import type {
  VerifiedOAuthIdToken,
  VerifyGoogleIdTokenOptions,
} from '../types/oauth-id-token.types';

const GOOGLE_JWKS_URL = 'https://www.googleapis.com/oauth2/v3/certs';
const GOOGLE_ISSUERS = ['https://accounts.google.com', 'accounts.google.com'];
const DEFAULT_JWKS_TTL_MS = 5 * 60 * 1000;
const MIN_JWKS_TTL_MS = 60 * 1000;
const MAX_JWKS_TTL_MS = 6 * 60 * 60 * 1000;
const UNKNOWN_KID_REFRESH_COOLDOWN_MS = 30 * 1000;
const JWKS_FETCH_TIMEOUT_MS = 10 * 1000;
const MAX_KID_LENGTH = 128;

type CachedJwks = {
  jwks: ReturnType<typeof createLocalJWKSet>;
  kids: Set<string>;
  fetchedAtMs: number;
  expiresAtMs: number;
};

let cachedGoogleJwks: CachedJwks | null = null;
let inFlightJwksFetch: Promise<CachedJwks> | null = null;

export function resetGoogleJwksCacheForTesting(): void {
  cachedGoogleJwks = null;
  inFlightJwksFetch = null;
}

export async function verifyGoogleIdToken(
  idToken: string,
  options: VerifyGoogleIdTokenOptions,
): Promise<VerifiedOAuthIdToken> {
  const expectedClientId = options.expectedClientId?.trim();
  if (!expectedClientId) {
    throw new BadRequestException(
      "OAuth provider 'google' is missing a configured clientId",
    );
  }

  if (typeof idToken !== 'string' || idToken.split('.').length !== 3) {
    throw new UnauthorizedException('Invalid Google ID token');
  }

  const header = readProtectedHeader(idToken);
  if (
    header.alg !== 'RS256' ||
    typeof header.kid !== 'string' ||
    header.kid.length === 0 ||
    header.kid.length > MAX_KID_LENGTH
  ) {
    throw new UnauthorizedException('Invalid Google ID token');
  }

  const nowMs = options.nowMs ?? Date.now();
  const fetcher = options.fetcher ?? globalThis.fetch;
  const keySet = await resolveGoogleKeySet(header.kid, nowMs, fetcher);

  if (!keySet.kids.has(header.kid)) {
    throw new UnauthorizedException('Invalid Google ID token');
  }

  let payload: JWTPayload;
  try {
    const verified = await jwtVerify(idToken, keySet.jwks, {
      algorithms: ['RS256'],
      issuer: GOOGLE_ISSUERS,
      audience: expectedClientId,
      clockTolerance: 5,
      currentDate: new Date(nowMs),
    });
    payload = verified.payload;
  } catch (error: unknown) {
    const code =
      error && typeof error === 'object' && 'code' in error
        ? String((error as { code?: unknown }).code)
        : '';
    if (code === 'ERR_JWT_EXPIRED') {
      throw new UnauthorizedException('Google ID token has expired');
    }
    throw new UnauthorizedException('Invalid Google ID token');
  }

  if (typeof payload.exp !== 'number' || !Number.isFinite(payload.exp)) {
    throw new UnauthorizedException('Invalid Google ID token');
  }

  const sub = typeof payload.sub === 'string' ? payload.sub.trim() : '';
  const email = typeof payload.email === 'string' ? payload.email.trim() : '';
  if (!sub || !email) {
    throw new UnauthorizedException(
      'Google ID token is missing required identity claims',
    );
  }

  if (payload.email_verified !== true) {
    throw new UnauthorizedException('Google account email is not verified');
  }

  if (options.expectedNonce !== undefined) {
    if (
      typeof payload.nonce !== 'string' ||
      !constantTimeStringEqual(payload.nonce, options.expectedNonce)
    ) {
      throw new UnauthorizedException('Invalid Google ID token nonce');
    }
  }

  const userInfo = mapGooglePayloadToUserInfo(payload, sub, email);
  return {
    userInfo,
    expiresAt: payload.exp,
  };
}

function readProtectedHeader(idToken: string): {
  alg?: unknown;
  kid?: unknown;
} {
  try {
    return decodeProtectedHeader(idToken);
  } catch {
    throw new UnauthorizedException('Invalid Google ID token');
  }
}

async function resolveGoogleKeySet(
  kid: string,
  nowMs: number,
  fetcher: typeof fetch,
): Promise<CachedJwks> {
  if (cachedGoogleJwks && nowMs < cachedGoogleJwks.expiresAtMs) {
    if (cachedGoogleJwks.kids.has(kid)) {
      return cachedGoogleJwks;
    }
    if (nowMs - cachedGoogleJwks.fetchedAtMs < UNKNOWN_KID_REFRESH_COOLDOWN_MS) {
      return cachedGoogleJwks;
    }
  }

  return fetchGoogleKeySet(nowMs, fetcher);
}

async function fetchGoogleKeySet(
  nowMs: number,
  fetcher: typeof fetch,
): Promise<CachedJwks> {
  if (!inFlightJwksFetch) {
    inFlightJwksFetch = loadGoogleKeySetFromNetwork(nowMs, fetcher).finally(
      () => {
        inFlightJwksFetch = null;
      },
    );
  }

  return inFlightJwksFetch;
}

async function loadGoogleKeySetFromNetwork(
  nowMs: number,
  fetcher: typeof fetch,
): Promise<CachedJwks> {
  let response: Response;
  try {
    response = await fetcher(GOOGLE_JWKS_URL, {
      method: 'GET',
      redirect: 'error',
      headers: {
        Accept: 'application/json',
      },
      signal: AbortSignal.timeout(JWKS_FETCH_TIMEOUT_MS),
    });
  } catch {
    throw new ServiceUnavailableException(
      'Failed to fetch Google signing keys',
    );
  }

  if (!response.ok) {
    throw new ServiceUnavailableException(
      'Failed to fetch Google signing keys',
    );
  }

  let body: unknown;
  try {
    body = await response.json();
  } catch {
    throw new ServiceUnavailableException(
      'Google signing keys response is invalid',
    );
  }

  if (!isValidJwks(body)) {
    throw new ServiceUnavailableException(
      'Google signing keys response is invalid',
    );
  }

  const kids = new Set<string>();
  for (const key of body.keys) {
    if (typeof key.kid === 'string' && key.kid.length > 0) {
      kids.add(key.kid);
    }
  }
  if (kids.size === 0) {
    throw new ServiceUnavailableException(
      'Google signing keys response contains no usable keys',
    );
  }

  const ttlMs = parseCacheControlMaxAgeMs(
    response.headers?.get?.('cache-control') ?? null,
  );
  const next: CachedJwks = {
    jwks: createLocalJWKSet(body),
    kids,
    fetchedAtMs: nowMs,
    expiresAtMs: nowMs + ttlMs,
  };
  cachedGoogleJwks = next;
  return next;
}

function isValidJwks(value: unknown): value is JSONWebKeySet {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const keys = (value as { keys?: unknown }).keys;
  return Array.isArray(keys) && keys.length > 0;
}

function parseCacheControlMaxAgeMs(headerValue: string | null): number {
  if (!headerValue) return DEFAULT_JWKS_TTL_MS;
  const match = /\bmax-age=(\d+)\b/i.exec(headerValue);
  if (!match) return DEFAULT_JWKS_TTL_MS;
  const seconds = Number(match[1]);
  if (!Number.isFinite(seconds) || seconds <= 0) {
    return DEFAULT_JWKS_TTL_MS;
  }
  const ms = seconds * 1000;
  return Math.min(Math.max(ms, MIN_JWKS_TTL_MS), MAX_JWKS_TTL_MS);
}

function constantTimeStringEqual(left: string, right: string): boolean {
  const leftBuf = Buffer.from(left, 'utf8');
  const rightBuf = Buffer.from(right, 'utf8');
  if (leftBuf.length !== rightBuf.length) {
    return false;
  }
  return timingSafeEqual(leftBuf, rightBuf);
}

function mapGooglePayloadToUserInfo(
  payload: JWTPayload,
  sub: string,
  email: string,
): OAuthProviderUserInfo {
  const record = payload as Record<string, unknown>;
  const profile: OAuthProfile = {
    providerUserId: sub,
    email,
    emailVerified: true,
    name: toStringOrNull(record.name),
    givenName: toStringOrNull(record.given_name),
    familyName: toStringOrNull(record.family_name),
    username: null,
    avatarUrl: toStringOrNull(record.picture),
    profileUrl: toStringOrNull(record.profile),
    locale: toStringOrNull(record.locale),
  };

  const claims: Record<string, unknown> = { ...record };
  for (const key of [
    'sub',
    'email',
    'email_verified',
    'name',
    'given_name',
    'family_name',
    'picture',
    'profile',
    'locale',
    'access_token',
    'refresh_token',
    'id_token',
  ]) {
    delete claims[key];
  }

  return { profile, claims };
}

function toStringOrNull(value: unknown): string | null {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed || null;
  }
  return null;
}
