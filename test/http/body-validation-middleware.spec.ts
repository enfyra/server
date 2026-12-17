import { describe, it, expect, beforeEach, vi } from 'vitest';
import {
  bodyValidationMiddleware,
  invalidateBodyValidationCache,
} from '../../src/http/middlewares/body-validation.middleware';
import { CACHE_IDENTIFIERS } from '../../src/shared/utils/cache-events.constants';
import { MutationBodyValidationService } from '../../src/modules/dynamic-api/services/mutation-body-validation.service';
import * as zodFromMetadataModule from '../../src/shared/utils/zod-from-metadata';

function makeMetadata(tableMeta: any) {
  const tables = new Map([[tableMeta.name, tableMeta]]);
  return { tables, tablesList: [tableMeta], version: 1, timestamp: new Date() };
}

function makeContainer(opts: {
  existingRecord?: any;
  fieldPermissionPolicies?: any[];
  tableMeta: any;
  rulesByColumn?: Map<string, any[]>;
  runtimeMetadata?: any;
  runtimeRulesByColumn?: Map<string, any[]>;
}) {
  const metadata = makeMetadata(opts.tableMeta);
  const metadataCache: any = {
    getMetadata: vi.fn(async () => metadata),
  };
  const ruleCache: any = {
    getCacheAsync: vi.fn(async () => opts.rulesByColumn ?? new Map()),
  };
  const runtimeRegistryService = {
    requireMetadata: vi.fn(() => opts.runtimeMetadata ?? metadata),
    requireActiveData: vi.fn((identifier: string) => {
      if (identifier === CACHE_IDENTIFIERS.COLUMN_RULE) {
        return opts.runtimeRulesByColumn ?? opts.rulesByColumn ?? new Map();
      }
      throw new Error(`Unexpected runtime cache ${identifier}`);
    }),
    getFieldPermissionPoliciesFor: vi.fn(
      () => opts.fieldPermissionPolicies ?? [],
    ),
  };
  const queryBuilderService = {
    find: vi.fn(async () => ({
      data: opts.existingRecord ? [opts.existingRecord] : [],
    })),
  };
  const eventEmitter = { on: vi.fn() };
  return {
    cradle: {
      metadataCacheService: metadataCache,
      columnRuleCacheBuilder: ruleCache,
      queryBuilderService,
      runtimeRegistryService,
      mutationBodyValidationService: new MutationBodyValidationService({
        runtimeRegistryService,
        queryBuilderService,
      } as any),
      eventEmitter,
    },
  } as any;
}

function makeReqRes(req: any) {
  const res: any = {
    status: vi.fn().mockReturnThis(),
    json: vi.fn().mockReturnThis(),
  };
  const next = vi.fn();
  return { req, res, next };
}

function fieldPermissionPolicy({
  action,
  columnName,
  condition = null,
  effect,
}: {
  action: 'create' | 'update';
  columnName: string;
  condition?: any;
  effect: 'allow' | 'deny';
}) {
  return {
    unconditionalAllowedColumns: new Set(),
    unconditionalAllowedRelations: new Set(),
    unconditionalDeniedColumns: new Set(),
    unconditionalDeniedRelations: new Set(),
    rules: [
      {
        id: `${effect}-${action}-${columnName}`,
        isEnabled: true,
        action,
        effect,
        tableName: 'permission_post',
        roleId: null,
        allowedUserIds: ['editor'],
        columnName,
        relationPropertyName: null,
        condition,
      },
    ],
  };
}

beforeEach(() => {
  invalidateBodyValidationCache();
});

describe('bodyValidationMiddleware — skip conditions', () => {
  const tableMeta = {
    name: 'post',
    validateBody: true,
    columns: [{ id: 'c1', name: 'title', type: 'varchar', isNullable: false }],
    relations: [],
  };

  it('GET request → passes through', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'GET',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: {},
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('DELETE → passes through', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'DELETE',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: {},
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('No mainTable → passes through', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: {},
      body: {},
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('mainTable.validateBody=false → passes through (opt-out)', async () => {
    const off = { ...tableMeta, validateBody: false };
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta: off }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: off, path: '/' + off.name },
      body: {},
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('mainTable.validateBody=undefined → validates by default (auto-on)', async () => {
    const auto = { ...tableMeta };
    delete auto.validateBody;
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta: auto }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: auto, path: '/' + auto.name },
      body: {},
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (!err || !/title is required/.test((err.messages || []).join('|'))) {
      throw new Error(
        `Expected "title is required", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });

  it('Non-canonical path (custom route) → passes through', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/auth/login' },
      body: {},
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('Canonical collection path /:tableName → validates', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/post' },
      body: {},
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (!err || !/title is required/.test((err.messages || []).join('|'))) {
      throw new Error(
        `Expected "title is required", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });

  it('Canonical item path /:tableName/:id → validates (PATCH)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'PATCH',
      routeData: { mainTable: tableMeta, path: '/post/:id' },
      body: { title: 123 },
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (
      !err ||
      !/title must be a string/.test((err.messages || []).join('|'))
    ) {
      throw new Error(
        `Expected "title must be a string", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });
});

describe('bodyValidationMiddleware — field-permission input stripping', () => {
  const tableMeta = {
    name: 'permission_post',
    validateBody: true,
    columns: [
      { id: 'id', name: 'id', type: 'int', isPrimary: true, isNullable: false },
      { id: 'title', name: 'title', type: 'varchar', isPublished: true, isNullable: false },
      {
        id: 'public-optional',
        name: 'publicOptional',
        type: 'varchar',
        isPublished: true,
        isNullable: true,
      },
      {
        id: 'private',
        name: 'privateValue',
        type: 'varchar',
        isPublished: false,
        isNullable: true,
      },
    ],
    relations: [],
  };

  it('strips an unauthorized private POST field before type validation', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: {
        context: { $user: { id: 'editor' } },
        mainTable: tableMeta,
        path: '/permission_post',
      },
      body: { title: 'public', privateValue: 123 },
    });

    await mw(req, res, next);

    expect(next).toHaveBeenCalledWith();
    expect(req.body).toEqual({ title: 'public' });
  });

  it('strips an explicitly denied published POST field before type validation', async () => {
    const mw = bodyValidationMiddleware(
      makeContainer({
        tableMeta,
        fieldPermissionPolicies: [
          fieldPermissionPolicy({
            action: 'create',
            columnName: 'publicOptional',
            effect: 'deny',
          }),
        ],
      }),
    );
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: {
        context: { $user: { id: 'editor' } },
        mainTable: tableMeta,
        path: '/permission_post',
      },
      body: { title: 'public', publicOptional: 123 },
    });

    await mw(req, res, next);

    expect(next).toHaveBeenCalledWith();
    expect(req.body).toEqual({ title: 'public' });
  });

  it('keeps an allowed private POST field and validates its value', async () => {
    const mw = bodyValidationMiddleware(
      makeContainer({
        tableMeta,
        fieldPermissionPolicies: [
          fieldPermissionPolicy({
            action: 'create',
            columnName: 'privateValue',
            effect: 'allow',
          }),
        ],
      }),
    );
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: {
        context: { $user: { id: 'editor' } },
        mainTable: tableMeta,
        path: '/permission_post',
      },
      body: { title: 'public', privateValue: 123 },
    });

    await mw(req, res, next);

    expect(next.mock.calls[0]?.[0]?.messages).toContain(
      'privateValue must be a string',
    );
    expect(req.body).toHaveProperty('privateValue', 123);
  });

  it('keeps a root-admin private POST field and validates its value', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: {
        context: { $user: { id: 'root', isRootAdmin: true } },
        mainTable: tableMeta,
        path: '/permission_post',
      },
      body: { title: 'public', privateValue: 123 },
    });

    await mw(req, res, next);

    expect(next.mock.calls[0]?.[0]?.messages).toContain(
      'privateValue must be a string',
    );
    expect(req.body).toHaveProperty('privateValue', 123);
  });

  it('strips a conditionally denied private PATCH field using the persisted record', async () => {
    const mw = bodyValidationMiddleware(
      makeContainer({
        tableMeta,
        existingRecord: { id: 7, ownerId: 'someone-else' },
        fieldPermissionPolicies: [
          fieldPermissionPolicy({
            action: 'update',
            columnName: 'privateValue',
            effect: 'allow',
            condition: { ownerId: { _eq: '@USER.id' } },
          }),
        ],
      }),
    );
    const { req, res, next } = makeReqRes({
      method: 'PATCH',
      params: { id: '7' },
      routeData: {
        context: { $user: { id: 'editor' } },
        mainTable: tableMeta,
        path: '/permission_post/:id',
      },
      body: { privateValue: 123 },
    });

    await mw(req, res, next);

    expect(next).toHaveBeenCalledWith();
    expect(req.body).toEqual({});
  });

  it('uses detected route captures before Express mounts the PATCH handler', async () => {
    const container = makeContainer({
      tableMeta,
      existingRecord: { id: 7, ownerId: 'editor' },
      fieldPermissionPolicies: [fieldPermissionPolicy({ action: 'update', columnName: 'privateValue', effect: 'allow', condition: { ownerId: { _eq: '@USER.id' } } })],
    });
    const { req, res, next } = makeReqRes({
      method: 'PATCH', params: {},
      routeData: { params: { id: '7' }, context: { $user: { id: 'editor' } }, mainTable: tableMeta, path: '/permission_post' },
      body: { privateValue: 'retained' },
    });
    await bodyValidationMiddleware(container)(req, res, next);
    expect(next).toHaveBeenCalledWith();
    expect(req.body).toEqual({ privateValue: 'retained' });
    expect(container.cradle.queryBuilderService.find).toHaveBeenCalledWith(expect.objectContaining({ filter: { id: { _eq: '7' } } }));
  });

  it('keeps a conditionally allowed private PATCH field for validation', async () => {
    const mw = bodyValidationMiddleware(
      makeContainer({
        tableMeta,
        existingRecord: { id: 7, ownerId: 'editor' },
        fieldPermissionPolicies: [
          fieldPermissionPolicy({
            action: 'update',
            columnName: 'privateValue',
            effect: 'allow',
            condition: { ownerId: { _eq: '@USER.id' } },
          }),
        ],
      }),
    );
    const { req, res, next } = makeReqRes({
      method: 'PATCH',
      params: { id: '7' },
      routeData: {
        context: { $user: { id: 'editor' } },
        mainTable: tableMeta,
        path: '/permission_post/:id',
      },
      body: { privateValue: 123 },
    });

    await mw(req, res, next);

    expect(next.mock.calls[0]?.[0]?.messages).toContain(
      'privateValue must be a string',
    );
    expect(req.body).toHaveProperty('privateValue', 123);
  });
});

describe('bodyValidationMiddleware — POST validates on create', () => {
  const tableMeta = {
    name: 'post',
    validateBody: true,
    columns: [
      { id: 'c1', name: 'title', type: 'varchar', isNullable: false },
      { id: 'c2', name: 'body', type: 'text', isNullable: true },
    ],
    relations: [],
  };

  it('valid body passes', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { title: 'Hello' },
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('missing required field throws BadRequest', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: {},
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (!err || !/title is required/.test((err.messages || []).join('|'))) {
      throw new Error(
        `Expected "title is required", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });

  it('wrong type throws BadRequest', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { title: 123 },
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (
      !err ||
      !/title must be a string/.test((err.messages || []).join('|'))
    ) {
      throw new Error(
        `Expected "title must be a string", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });

  it('unknown key rejected (strict)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { title: 'x', malicious: 1 },
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (
      !err ||
      !/malicious is not allowed/.test((err.messages || []).join('|'))
    ) {
      throw new Error(
        `Expected "malicious is not allowed", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });

  it('non-null generated columns are not required by request validation', async () => {
    const generatedMeta = {
      ...tableMeta,
      columns: [
        ...tableMeta.columns,
        {
          id: 'c3',
          name: 'serverValue',
          type: 'varchar',
          isGenerated: true,
          isNullable: false,
        },
      ],
    };
    const mw = bodyValidationMiddleware(
      makeContainer({ tableMeta: generatedMeta }),
    );
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: generatedMeta, path: '/' + generatedMeta.name },
      body: { title: 'Hello' },
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });
});

describe('bodyValidationMiddleware — PATCH update mode', () => {
  const tableMeta = {
    name: 'post',
    validateBody: true,
    columns: [{ id: 'c1', name: 'title', type: 'varchar', isNullable: false }],
    relations: [],
  };

  it('PATCH with partial body passes (all fields optional)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'PATCH',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: {},
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });

  it('PATCH with wrong type still rejected', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { req, res, next } = makeReqRes({
      method: 'PATCH',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { title: 123 },
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (
      !err ||
      !/title must be a string/.test((err.messages || []).join('|'))
    ) {
      throw new Error(
        `Expected "title must be a string", got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });
});

describe('bodyValidationMiddleware — column rules applied', () => {
  const tableMeta = {
    name: 'user',
    validateBody: true,
    columns: [{ id: 'c1', name: 'email', type: 'varchar', isNullable: false }],
    relations: [],
  };
  const rules = new Map<string, any[]>();
  rules.set('c1', [
    {
      id: 'r1',
      ruleType: 'format',
      value: { v: 'email' },
      message: null,
      isEnabled: true,
      columnId: 'c1',
    },
  ]);

  it('format:email rule enforced', async () => {
    const mw = bodyValidationMiddleware(
      makeContainer({ tableMeta, rulesByColumn: rules }),
    );
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { email: 'nope' },
    });
    await mw(req, res, next);
    const err = next.mock.calls[0]?.[0];
    if (!err || !/email/.test((err.messages || []).join('|'))) {
      throw new Error(
        `Expected email error, got: ${JSON.stringify(err?.messages || err?.message)}`,
      );
    }
  });

  it('valid email passes', async () => {
    const mw = bodyValidationMiddleware(
      makeContainer({ tableMeta, rulesByColumn: rules }),
    );
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { email: 'a@b.com' },
    });
    await mw(req, res, next);
    expect(next).toHaveBeenCalledWith();
  });
});

describe('bodyValidationMiddleware — runtime registry view', () => {
  const tableMeta = {
    name: 'post',
    validateBody: true,
    columns: [{ id: 'c1', name: 'title', type: 'varchar', isNullable: false }],
    relations: [],
  };

  it('uses active registry metadata and column rules before cache services', async () => {
    const runtimeMetadata = makeMetadata(tableMeta);
    const runtimeRulesByColumn = new Map([
      [
        'c1',
        [
          {
            id: 'r1',
            ruleType: 'minLength',
            value: { v: 3 },
            message: 'Title is too short',
          },
        ],
      ],
    ]);
    const container = makeContainer({
      tableMeta,
      runtimeMetadata,
      runtimeRulesByColumn,
    });
    const mw = bodyValidationMiddleware(container);
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
      body: { title: 'hi' },
    });

    await mw(req, res, next);

    expect(next.mock.calls[0][0]).toBeInstanceOf(Error);
    expect(
      container.cradle.metadataCacheService.getMetadata,
    ).not.toHaveBeenCalled();
    expect(
      container.cradle.columnRuleCacheBuilder.getCacheAsync,
    ).not.toHaveBeenCalled();
  });
});

describe('bodyValidationMiddleware — schema rebuilding', () => {
  const tableMeta = {
    name: 'post',
    validateBody: true,
    columns: [{ id: 'c1', name: 'title', type: 'varchar', isNullable: false }],
    relations: [],
  };

  it('second request with same metadata version rebuilds schema', async () => {
    const container = makeContainer({ tableMeta });
    const getMetaSpy = vi.spyOn(
      container.cradle.runtimeRegistryService,
      'requireMetadata',
    );
    const getRulesSpy = vi.spyOn(
      container.cradle.runtimeRegistryService,
      'requireActiveData',
    );
    getMetaSpy.mockReturnValue({
      tables: new Map([[tableMeta.name, tableMeta]]),
      tablesList: [tableMeta],
      version: 1,
      timestamp: new Date(),
    } as any);
    const mw = bodyValidationMiddleware(container);
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: { title: 'x' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    const firstTotal = getMetaSpy.mock.calls.length;
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: { title: 'y' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    const secondTotal = getMetaSpy.mock.calls.length;

    expect(secondTotal - firstTotal).toBe(1);
    expect(getRulesSpy).toHaveBeenCalledTimes(2);
  });

  it('metadata version change still validates from current metadata', async () => {
    const container = makeContainer({ tableMeta });
    let currentVersion = 1;
    const getMetaSpy = vi.spyOn(
      container.cradle.runtimeRegistryService,
      'requireMetadata',
    );
    getMetaSpy.mockImplementation(
      () =>
        ({
          tables: new Map([[tableMeta.name, tableMeta]]),
          tablesList: [tableMeta],
          version: currentVersion,
          timestamp: new Date(),
        }) as any,
    );
    const mw = bodyValidationMiddleware(container);
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: { title: 'x' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    const firstTotal = getMetaSpy.mock.calls.length;

    currentVersion = 2;
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: { title: 'y' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    const secondTotal = getMetaSpy.mock.calls.length;

    expect(secondTotal - firstTotal).toBe(1);
  });

  it('invalidateBodyValidationCache() is a compatibility no-op', async () => {
    const container = makeContainer({ tableMeta });
    const getMetaSpy = vi.spyOn(
      container.cradle.runtimeRegistryService,
      'requireMetadata',
    );
    const mw = bodyValidationMiddleware(container);
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: { title: 'x' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    const beforeInv = getMetaSpy.mock.calls.length;

    invalidateBodyValidationCache();
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: { title: 'y' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    expect(getMetaSpy.mock.calls.length).toBeGreaterThan(beforeInv);
  });
});

describe('bodyValidationMiddleware — defensive body handling', () => {
  const tableMeta = {
    name: 'post',
    validateBody: true,
    columns: [{ id: 'c1', name: 'title', type: 'varchar', isNullable: false }],
    relations: [],
  };

  function expectNextError(next: any, regex: RegExp) {
    const err = next.mock.calls[0]?.[0];
    if (!err) throw new Error('next not called with error');
    if (!regex.test((err.messages || []).join('|') || err.message || '')) {
      throw new Error(
        `Error mismatch: ${JSON.stringify(err.messages || err.message)}`,
      );
    }
  }

  it('body = null → next(BadRequest) with "body is required"', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { res, next } = makeReqRes({});
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/post' },
        body: null,
      } as any,
      res,
      next,
    );
    expectNextError(next, /body is required/);
  });

  it('body = undefined → next(BadRequest)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { res, next } = makeReqRes({});
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/post' },
        body: undefined,
      } as any,
      res,
      next,
    );
    expectNextError(next, /body is required/);
  });

  it('body = array → next(BadRequest)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { res, next } = makeReqRes({});
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/post' },
        body: [{ title: 'x' }],
      } as any,
      res,
      next,
    );
    expectNextError(next, /body must be an object, not an array/);
  });

  it('body = string → next(BadRequest)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { res, next } = makeReqRes({});
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/post' },
        body: 'raw',
      } as any,
      res,
      next,
    );
    expectNextError(next, /body must be an object/);
  });

  it('body = number → next(BadRequest)', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { res, next } = makeReqRes({});
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/post' },
        body: 42,
      } as any,
      res,
      next,
    );
    expectNextError(next, /body must be an object/);
  });
});

describe('bodyValidationMiddleware — runtime metadata missing', () => {
  it('requireMetadata fails clearly instead of silently skipping validation', async () => {
    const tableMeta = {
      name: 'post',
      validateBody: true,
      columns: [
        { id: 'c1', name: 'title', type: 'varchar', isNullable: false },
      ],
      relations: [],
    };
    const container = makeContainer({ tableMeta });
    container.cradle.runtimeRegistryService.requireMetadata = vi.fn(() => {
      throw new Error('Runtime cache metadata is not activated');
    });
    const mw = bodyValidationMiddleware(container);
    const { req, res, next } = makeReqRes({
      method: 'POST',
      routeData: { mainTable: tableMeta, path: '/post' },
      body: {},
    });
    await expect(mw(req, res, next)).rejects.toThrow(
      'Runtime cache metadata is not activated',
    );
    expect(next).not.toHaveBeenCalled();
  });
});

describe('bodyValidationMiddleware — error format', () => {
  const tableMeta = {
    name: 'user',
    validateBody: true,
    columns: [
      { id: 'c1', name: 'email', type: 'varchar', isNullable: false },
      { id: 'c2', name: 'age', type: 'int', isNullable: false },
    ],
    relations: [],
  };

  it('error passed to next() is BadRequestException with messages string[]', async () => {
    const mw = bodyValidationMiddleware(makeContainer({ tableMeta }));
    const { res, next } = makeReqRes({});
    await mw(
      {
        method: 'POST',
        routeData: { mainTable: tableMeta, path: '/' + tableMeta.name },
        body: {},
      } as any,
      res,
      next,
    );
    const err = next.mock.calls[0]?.[0];
    expect(err).toBeDefined();
    expect(err.statusCode).toBe(400);
    expect(Array.isArray(err.messages)).toBe(true);
    expect(err.messages).toContain('email is required');
    expect(err.messages).toContain('age is required');
  });
});

describe('bodyValidationMiddleware — schema cache and PATCH conditional read gate', () => {
  const tableMeta = {
    name: 'permission_post',
    validateBody: true,
    columns: [
      { id: 'id', name: 'id', type: 'int', isPrimary: true, isNullable: false },
      { id: 'title', name: 'title', type: 'varchar', isPublished: true, isNullable: false },
      {
        id: 'private',
        name: 'privateValue',
        type: 'varchar',
        isPublished: false,
        isNullable: true,
      },
    ],
    relations: [],
  };

  it('reuses cached Zod schema for matching metadata and column-rule snapshots and rebuilds when either changes', async () => {
    const spy = vi.spyOn(zodFromMetadataModule, 'buildZodFromMetadata');
    try {
      const runtimeMetadataA = makeMetadata(tableMeta);
      const runtimeRulesA = new Map();
      const container = makeContainer({
        tableMeta,
        runtimeMetadata: runtimeMetadataA,
        runtimeRulesByColumn: runtimeRulesA,
      });
      const mw = bodyValidationMiddleware(container);

      await mw(
        {
          method: 'POST',
          routeData: { mainTable: tableMeta, path: '/permission_post' },
          body: { title: 'one' },
        } as any,
        makeReqRes({}).res,
        makeReqRes({}).next,
      );
      await mw(
        {
          method: 'POST',
          routeData: { mainTable: tableMeta, path: '/permission_post' },
          body: { title: 'two' },
        } as any,
        makeReqRes({}).res,
        makeReqRes({}).next,
      );
      expect(spy).toHaveBeenCalledTimes(1);

      const runtimeMetadataB = makeMetadata(tableMeta);
      container.cradle.runtimeRegistryService.requireMetadata.mockReturnValue(
        runtimeMetadataB,
      );
      await mw(
        {
          method: 'POST',
          routeData: { mainTable: tableMeta, path: '/permission_post' },
          body: { title: 'three' },
        } as any,
        makeReqRes({}).res,
        makeReqRes({}).next,
      );
      expect(spy).toHaveBeenCalledTimes(2);

      container.cradle.runtimeRegistryService.requireActiveData.mockReturnValue(
        new Map(),
      );
      await mw(
        {
          method: 'POST',
          routeData: { mainTable: tableMeta, path: '/permission_post' },
          body: { title: 'four' },
        } as any,
        makeReqRes({}).res,
        makeReqRes({}).next,
      );
      expect(spy).toHaveBeenCalledTimes(3);
    } finally {
      spy.mockRestore();
    }
  });

  it('skips PATCH pre-validation SELECT for root admin, unconditional policies, and untouched conditional fields', async () => {
    const rootContainer = makeContainer({
      tableMeta,
      fieldPermissionPolicies: [
        fieldPermissionPolicy({
          action: 'update',
          columnName: 'privateValue',
          effect: 'allow',
          condition: { ownerId: { _eq: '@USER.id' } },
        }),
      ],
    });
    await bodyValidationMiddleware(rootContainer)(
      {
        method: 'PATCH',
        params: { id: '7' },
        routeData: {
          context: { $user: { id: 'root', isRootAdmin: true } },
          mainTable: tableMeta,
          path: '/permission_post/:id',
        },
        body: { privateValue: 'ok' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    expect(rootContainer.cradle.queryBuilderService.find).not.toHaveBeenCalled();

    const noRuleContainer = makeContainer({ tableMeta });
    await bodyValidationMiddleware(noRuleContainer)(
      {
        method: 'PATCH',
        params: { id: '7' },
        routeData: {
          context: { $user: { id: 'editor' } },
          mainTable: tableMeta,
          path: '/permission_post/:id',
        },
        body: { title: 'updated' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    expect(noRuleContainer.cradle.queryBuilderService.find).not.toHaveBeenCalled();

    const untouchedFieldContainer = makeContainer({
      tableMeta,
      fieldPermissionPolicies: [
        fieldPermissionPolicy({
          action: 'update',
          columnName: 'privateValue',
          effect: 'allow',
          condition: { ownerId: { _eq: '@USER.id' } },
        }),
      ],
    });
    await bodyValidationMiddleware(untouchedFieldContainer)(
      {
        method: 'PATCH',
        params: { id: '7' },
        routeData: {
          context: { $user: { id: 'editor' } },
          mainTable: tableMeta,
          path: '/permission_post/:id',
        },
        body: { title: 'updated' },
      } as any,
      makeReqRes({}).res,
      makeReqRes({}).next,
    );
    expect(
      untouchedFieldContainer.cradle.queryBuilderService.find,
    ).not.toHaveBeenCalled();
  });
});
