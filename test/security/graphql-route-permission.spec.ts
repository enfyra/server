import jwt from 'jsonwebtoken';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { DynamicResolver } from '../../src/modules/graphql/resolvers/dynamic.resolver';
import {
  AuthenticationService,
  JwtVerifierService,
} from '../../src/domain/auth';

const mocks = vi.hoisted(() => ({
  loadCachedUserWithRoles: vi.fn(),
}));

vi.mock('../../src/shared/utils/load-user-with-role.util', () => ({
  loadCachedUserWithRoles: mocks.loadCachedUserWithRoles,
  withUserRequestContext: (user: any) => user,
}));

const baseDefinition = {
  id: 'graphql-1',
  isEnabled: true,
  isSystem: false,
  description: null,
  metadata: null,
  tableName: 'posts',
  publicOperations: [],
  permissions: [],
};

function makeResolver(definition: any = baseDefinition) {
  const authenticationService = new AuthenticationService({
    queryBuilderService: {},
    patVerifierService: {
      validateAccessPayload: vi.fn().mockResolvedValue(true),
    } as any,
    jwtVerifierService: new JwtVerifierService({
      envService: { get: () => 'test-secret' } as any,
    }),
  });
  const mainRepo = {
    update: vi.fn().mockResolvedValue({ data: [{ id: '1', title: 'Updated' }] }),
  };
  const runtimeRegistryService = {
    getGraphqlDefinitionForTable: vi.fn().mockReturnValue(definition),
    getGuardsForGraphql: vi.fn().mockReturnValue([]),
  };
  const resolver = new DynamicResolver({
    repoRegistryService: {
      createReposProxy: vi.fn().mockReturnValue({ main: mainRepo }),
    },
    runtimeRegistryService,
    dynamicContextFactory: {
      createGraphql: vi.fn().mockImplementation((input) => ({
        $user: input.user,
        $body: input.body,
        $params: input.params,
      })),
    },
    authenticationService,
    mutationBodyValidationService: {
      validate: vi.fn(async ({ body }) => ({ body })),
    },
    guardEvaluatorService: {},
    guardAlertService: { recordAlert: vi.fn() },
  } as any);

  return { resolver, mainRepo, runtimeRegistryService };
}

function requestContext(token?: string) {
  return {
    request: {
      headers: new Map(token ? [['authorization', `Bearer ${token}`]] : []),
    },
  };
}

function sessionToken(id = 'user-1') {
  return jwt.sign({ id, tokenType: 'session' }, 'test-secret');
}

async function runUpdate(
  resolver: DynamicResolver,
  context = requestContext(),
) {
  return resolver.dynamicMutationResolver(
    'update_posts',
    { id: '1', input: { title: 'Changed' } },
    context,
    {},
  );
}

describe('DynamicResolver independent GraphQL operation access', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mocks.loadCachedUserWithRoles.mockResolvedValue({
      id: 'user-1',
      roles: [{ id: 'role-user' }],
      isRootAdmin: false,
    });
  });

  it('returns 404 when GraphQL is disabled', async () => {
    const { resolver } = makeResolver({ ...baseDefinition, isEnabled: false });
    await expect(runUpdate(resolver)).rejects.toMatchObject({
      extensions: { code: '404' },
    });
  });

  it('allows anonymous access only for public operations', async () => {
    const { resolver, mainRepo } = makeResolver({
      ...baseDefinition,
      publicOperations: ['UPDATE'],
    });

    await runUpdate(resolver);
    expect(mainRepo.update).toHaveBeenCalledOnce();
    expect(mocks.loadCachedUserWithRoles).not.toHaveBeenCalled();
  });

  it('returns 401 for a private operation without a token', async () => {
    const { resolver, mainRepo } = makeResolver();
    await expect(runUpdate(resolver)).rejects.toMatchObject({
      extensions: { code: '401' },
    });
    expect(mainRepo.update).not.toHaveBeenCalled();
  });

  it('returns 403 for an authenticated user without a matching permission', async () => {
    const { resolver, mainRepo } = makeResolver();
    await expect(
      runUpdate(resolver, requestContext(sessionToken())),
    ).rejects.toMatchObject({ extensions: { code: '403' } });
    expect(mainRepo.update).not.toHaveBeenCalled();
  });

  it('allows a matching role permission', async () => {
    const { resolver, mainRepo } = makeResolver({
      ...baseDefinition,
      permissions: [
        {
          isEnabled: true,
          roleId: 'role-user',
          allowedUserIds: [],
          operations: ['UPDATE'],
        },
      ],
    });

    await runUpdate(resolver, requestContext(sessionToken()));
    expect(mainRepo.update).toHaveBeenCalledOnce();
  });

  it('allows a matching explicit-user permission', async () => {
    const { resolver, mainRepo } = makeResolver({
      ...baseDefinition,
      permissions: [
        {
          isEnabled: true,
          roleId: null,
          allowedUserIds: ['user-1', 'user-2'],
          operations: ['UPDATE'],
        },
      ],
    });

    await runUpdate(resolver, requestContext(sessionToken()));
    expect(mainRepo.update).toHaveBeenCalledOnce();
  });

  it('allows root admin for private operations', async () => {
    mocks.loadCachedUserWithRoles.mockResolvedValue({
      id: 'root-1',
      roles: [],
      isRootAdmin: true,
    });
    const { resolver, mainRepo } = makeResolver();

    await runUpdate(resolver, requestContext(sessionToken('root-1')));
    expect(mainRepo.update).toHaveBeenCalledOnce();
  });

  it('rejects an invalid supplied token even when the operation is public', async () => {
    const { resolver, mainRepo } = makeResolver({
      ...baseDefinition,
      publicOperations: ['UPDATE'],
    });
    const invalidToken = jwt.sign({ id: 'user-1' }, 'wrong-secret');

    await expect(
      runUpdate(resolver, requestContext(invalidToken)),
    ).rejects.toMatchObject({ extensions: { code: '401' } });
    expect(mainRepo.update).not.toHaveBeenCalled();
  });
});
