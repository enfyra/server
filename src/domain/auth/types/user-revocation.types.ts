export type UserRevocationOptions = {
  excludeSessionId?: string | number;
};

export type PreservedOAuthSession = {
  userId: string;
  sessionId: string;
};
