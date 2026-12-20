import type { ThrowGqlErrorOptions } from '../types/graphql-resolver.types';

let cachedGraphQL: typeof import('graphql') | null = null;

function getGraphQL(): typeof import('graphql') {
  if (!cachedGraphQL) cachedGraphQL = require('graphql');
  return cachedGraphQL!;
}

export function throwGqlError(
  code: string,
  message: string,
  options?: ThrowGqlErrorOptions,
): never {
  const extensions: Record<string, unknown> = { code };
  if (typeof options?.statusCode === 'number') {
    extensions.statusCode = options.statusCode;
  }
  if (options?.details !== undefined) {
    extensions.details = options.details;
  }

  const { GraphQLError } = getGraphQL();
  throw new GraphQLError(message, { extensions });
}
