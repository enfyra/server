import type { OAuthProviderUserInfo } from './oauth-lifecycle.types';

export type OAuthIdTokenInput = {
  idToken: string;
  nonce?: string;
};

export type VerifyGoogleIdTokenOptions = {
  expectedClientId: string;
  expectedNonce?: string;
  nowMs?: number;
  fetcher?: typeof fetch;
};

export type VerifiedOAuthIdToken = {
  userInfo: OAuthProviderUserInfo;
  expiresAt: number;
};
