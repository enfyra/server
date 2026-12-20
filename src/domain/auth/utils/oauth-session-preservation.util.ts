import type { TDynamicContext } from '../../../shared/types';
import type { PreservedOAuthSession } from '../types/user-revocation.types';

const preservedOAuthSessions = new WeakMap<
  TDynamicContext,
  PreservedOAuthSession
>();

export function setPreservedOAuthSession(
  ctx: TDynamicContext,
  session: PreservedOAuthSession,
): void {
  const userId = session.userId.trim();
  const sessionId = session.sessionId.trim();
  if (!userId || !sessionId) return;
  preservedOAuthSessions.set(ctx, { userId, sessionId });
}

export function getPreservedOAuthSessionId(
  ctx: TDynamicContext | undefined,
  targetUserId: string | number,
): string | undefined {
  if (!ctx) return undefined;
  const preserved = preservedOAuthSessions.get(ctx);
  if (!preserved) return undefined;
  return preserved.userId === String(targetUserId)
    ? preserved.sessionId
    : undefined;
}

export function clearPreservedOAuthSession(ctx: TDynamicContext): void {
  preservedOAuthSessions.delete(ctx);
}
