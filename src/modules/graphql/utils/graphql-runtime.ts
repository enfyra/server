let runtimeGraphQL: typeof import('graphql') | null = null;

export function setGraphQLRuntime(mod: typeof import('graphql')): void {
  runtimeGraphQL = mod;
}

export function getGraphQLRuntime(): typeof import('graphql') {
  if (!runtimeGraphQL) {
    runtimeGraphQL = require('graphql');
  }
  return runtimeGraphQL!;
}
