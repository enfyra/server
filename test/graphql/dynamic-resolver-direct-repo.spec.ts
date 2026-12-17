import { getIoAbortSignal } from '@enfyra/kernel';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { DynamicResolver } from '../../src/modules/graphql/resolvers/dynamic.resolver';
import { logStore } from '../../src/shared/log-store';
import {
  acknowledgeRuntimeLogs,
  peekRuntimeLogs,
} from '../../src/shared/runtime-log-buffer';

function drainBuffer() {
  for (;;) {
    const items = peekRuntimeLogs(500);
    if (items.length === 0) break;
    acknowledgeRuntimeLogs(items.map((item) => item.record.eventId));
  }
}

function makeDirectResolver(mainRepo: Record<string, unknown>) {
  const resolver = new DynamicResolver({
    repoRegistryService: {
      createReposProxy: vi.fn().mockReturnValue({ main: mainRepo }),
    } as any,
    runtimeRegistryService: {} as any,
    dynamicContextFactory: {
      createGraphql: vi.fn((input: any) => ({
        $user: input.user,
        $body: input.body,
        $params: input.params,
        $args: input.args,
        $query: input.query,
      })),
    } as any,
    authenticationService: {} as any,
    guardEvaluatorService: {} as any,
    guardAlertService: { recordAlert: vi.fn() } as any,
    mutationBodyValidationService: {
      validate: vi.fn(async ({ body }: { body: any }) => ({ body })),
    } as any,
  });
  (resolver as any).middleware = vi.fn(
    async (tableName: string) => ({
      mainTable: { name: tableName },
      user: { id: 'u1' },
    }),
  );
  return resolver;
}

describe('DynamicResolver direct $repos execution', () => {
  beforeEach(() => {
    drainBuffer();
  });

  afterEach(() => {
    vi.useRealTimers();
    drainBuffer();
  });

  it('converts Date values to ISO-8601 strings on query and mutation while preserving identity when unchanged', async () => {
    const createdAt = new Date('2026-04-28T12:34:56.789Z');
    const plain = { id: 2, title: 'No dates' };
    const resolver = makeDirectResolver({
      find: vi.fn().mockResolvedValue({
        data: [{ id: 1, createdAt }, plain],
      }),
      update: vi.fn().mockResolvedValue({
        data: [{ id: 1, updatedAt: createdAt }],
      }),
    });

    const queryRes: any = await resolver.dynamicResolver(
      'posts',
      {},
      { request: {} },
      { fieldNodes: [], fragments: {}, variableValues: {} } as any,
    );
    expect(queryRes.data[0].createdAt).toBe('2026-04-28T12:34:56.789Z');
    expect(queryRes.data[1]).toBe(plain);

    const mutRes: any = await resolver.dynamicMutationResolver(
      'update_posts',
      { id: 1, input: { title: 'Hi' } },
      { request: {} },
      {} as any,
    );
    expect(mutRes.updatedAt).toBe('2026-04-28T12:34:56.789Z');
  });

  it('handles cyclic objects during Date sanitization without throwing', async () => {
    const node: Record<string, unknown> = {
      id: 1,
      at: new Date('2026-01-01T00:00:00.000Z'),
    };
    node.self = node;
    const resolver = makeDirectResolver({
      find: vi.fn().mockResolvedValue({ data: [node] }),
    });

    const res: any = await resolver.dynamicResolver(
      'posts',
      {},
      { request: {} },
      { fieldNodes: [], fragments: {}, variableValues: {} } as any,
    );
    expect(res.data[0].at).toBe('2026-01-01T00:00:00.000Z');
  });

  it('provides IoAbortSignal, aborts on 30s timeout, and records a 504 system error', async () => {
    vi.useFakeTimers();
    let capturedSignal: AbortSignal | undefined;
    const resolver = makeDirectResolver({
      find: vi.fn(() => {
        capturedSignal = getIoAbortSignal();
        return new Promise(() => {});
      }),
    });

    const pending = resolver.dynamicResolver(
      'posts',
      {},
      { request: {} },
      { fieldNodes: [], fragments: {}, variableValues: {} } as any,
    );

    await Promise.all([
      expect(pending).rejects.toMatchObject({
        extensions: { code: 'SCRIPT_ERROR' },
        message: expect.stringContaining('timed out'),
      }),
      vi.advanceTimersByTimeAsync(30_000),
    ]);

    expect(capturedSignal).toBeDefined();
    expect(capturedSignal?.aborted).toBe(true);
    const errors = peekRuntimeLogs(10);
    expect(errors).toHaveLength(1);
    expect(errors[0]?.record.statusCode).toBe(504);
    expect(errors[0]?.record.component).toBe('GraphQL');
  });

  it('records system error for 5xx/unclassified failures but skips 4xx errors', async () => {
    const clientErr = Object.assign(new Error('Invalid filter'), {
      statusCode: 400,
    });
    const serverErr = Object.assign(new Error('DB connection lost'), {
      statusCode: 500,
    });
    const resolver = makeDirectResolver({
      find: vi
        .fn()
        .mockRejectedValueOnce(clientErr)
        .mockRejectedValueOnce(serverErr),
    });

    await expect(
      resolver.dynamicResolver(
        'posts',
        {},
        { request: {} },
        { fieldNodes: [], fragments: {}, variableValues: {} } as any,
      ),
    ).rejects.toMatchObject({ extensions: { code: 'SCRIPT_ERROR' } });
    expect(peekRuntimeLogs(10)).toHaveLength(0);

    await logStore.run({ correlationId: 'corr-gql-500' }, () =>
      expect(
        resolver.dynamicResolver(
          'posts',
          {},
          { request: {} },
          { fieldNodes: [], fragments: {}, variableValues: {} } as any,
        ),
      ).rejects.toMatchObject({ extensions: { code: 'SCRIPT_ERROR' } }),
    );
    const errors = peekRuntimeLogs(10);
    expect(errors).toHaveLength(1);
    expect(errors[0]?.record.correlationId).toBe('corr-gql-500');
    expect(errors[0]?.record.statusCode).toBe(500);
  });

  it('runs delete mutations directly via main.delete and returns confirmation string', async () => {
    const del = vi.fn().mockResolvedValue(undefined);
    const resolver = makeDirectResolver({ delete: del });

    const out = await resolver.dynamicMutationResolver(
      'delete_posts',
      { id: '99' },
      { request: {} },
      {} as any,
    );
    expect(del).toHaveBeenCalledWith({ id: '99' });
    expect(out).toBe('Delete id 99 successfully');
  });
});
