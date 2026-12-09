import { execFileSync } from 'node:child_process';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { EventEmitter2 } from 'eventemitter2';
import { DatabaseConfigService } from '../../src/shared/services';
import { GraphqlService } from '../../src/modules/graphql/services/graphql.service';

describe('GraphQL runtime single-realm execution', () => {
  it('builds schema and executes Yoga queries in Vitest', async () => {
    const prevDbUri = process.env.DB_URI;
    process.env.DB_URI = process.env.DB_URI || 'postgres://localhost/test';
    try {
      new DatabaseConfigService();
    } finally {
      if (prevDbUri === undefined) delete process.env.DB_URI;
      else process.env.DB_URI = prevDbUri;
    }

    const table = {
      name: 'posts',
      columns: [
        { name: 'id', type: 'int', isPrimary: true, isNullable: false, isPublished: true },
        { name: 'title', type: 'varchar', isNullable: false, isPublished: true },
      ],
      relations: [
        { propertyName: 'author', targetTable: { name: 'users' }, type: 'many-to-one' },
      ],
    };

    const service = new GraphqlService({
      runtimeRegistryService: {
        requireMetadata: () => ({ tables: new Map([['posts', table]]) }),
        getAllEnabledGraphqlDefinitions: () => [{ tableName: 'posts', isEnabled: true }],
        getMaxQueryDepth: () => 5,
      } as any,
      dynamicResolver: {
        dynamicResolver: async () => ({
          data: [{ id: 1, title: 'vitest-ok' }],
          meta: { totalCount: 1, filterCount: 1 },
        }),
        dynamicMutationResolver: async () => ({ data: [{ id: 1 }] }),
      } as any,
      eventEmitter: new EventEmitter2(),
      envService: { isProd: false } as any,
    });

    await service.reloadSchema();
    expect(service.getSchemaSdl()).toContain('type posts');

    const response = await service.getYogaApp().fetch('http://localhost/graphql', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        query: '{ posts { data { id title } meta { totalCount } } }',
      }),
    });
    const body = await response.json();
    expect(response.status).toBe(200);
    expect(body.errors).toBeUndefined();
    expect(body.data.posts.data[0].title).toBe('vitest-ok');
  });

  it('builds schema and executes Yoga queries in tsx dev runtime without dual-realm GraphQLSchema mismatch', () => {
    const serverRoot = join(__dirname, '../..');
    const tsxBin = join(serverRoot, 'node_modules/.bin/tsx');
    const script = `
      import { EventEmitter2 } from 'eventemitter2';
      import { DatabaseConfigService } from './src/shared/services';
      import { GraphqlService } from './src/modules/graphql/services/graphql.service';
      async function run() {
        new DatabaseConfigService();
        const table = {
          name: 'posts',
          columns: [
            { name: 'id', type: 'int', isPrimary: true, isNullable: false, isPublished: true },
            { name: 'title', type: 'varchar', isNullable: false, isPublished: true },
          ],
          relations: [{ propertyName: 'author', targetTable: { name: 'users' }, type: 'many-to-one' }],
        };
        const service = new GraphqlService({
          runtimeRegistryService: {
            requireMetadata: () => ({ tables: new Map([['posts', table]]) }),
            getAllEnabledGraphqlDefinitions: () => [{ tableName: 'posts', isEnabled: true }],
            getMaxQueryDepth: () => 5,
          } as any,
          dynamicResolver: {
            dynamicResolver: async () => ({ data: [{ id: 1, title: 'tsx-ok' }], meta: { totalCount: 1, filterCount: 1 } }),
            dynamicMutationResolver: async () => ({ data: [{ id: 1 }] }),
          } as any,
          eventEmitter: new EventEmitter2(),
          envService: { isProd: false } as any,
        });
        await service.reloadSchema();
        const res = await service.getYogaApp().fetch('http://localhost/graphql', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ query: '{ posts { data { id title } meta { totalCount } } }' }),
        });
        const body = await res.json();
        if (res.status !== 200 || body.errors || body.data?.posts?.data?.[0]?.title !== 'tsx-ok') {
          throw new Error(JSON.stringify(body));
        }
        process.stdout.write('OK');
      }
      run().catch((err) => { console.error(err); process.exit(1); });
    `;
    const out = execFileSync(tsxBin, ['-e', script], {
      cwd: serverRoot,
      env: {
        ...process.env,
        NODE_ENV: 'development',
        DB_URI: 'postgres://localhost/test',
        NODE_OPTIONS: '--no-node-snapshot',
      },
      timeout: 15_000,
      encoding: 'utf8',
    });
    expect(out.trim().endsWith('OK')).toBe(true);
  });
});
