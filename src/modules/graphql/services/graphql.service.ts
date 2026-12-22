import type { GraphQLSchema, GraphQLObjectType } from 'graphql';
import type { createYoga as CreateYogaFn } from 'graphql-yoga';
import { Logger } from '../../../shared/logger';
import { EventEmitter2 } from 'eventemitter2';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { DynamicResolver } from '../resolvers/dynamic.resolver';
import type { TableGraphQLDef } from '../types/graphql-schema.types';
import { CACHE_EVENTS } from '../../../shared/utils/cache-events.constants';
import { TCacheInvalidationPayload } from '../../../shared/types/cache.types';
import { EnvService } from '../../../shared/services';
import { logMemory } from '../../../shared/utils/memory-log.util';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import { setGraphQLRuntime } from '../utils/graphql-runtime';

type GraphQLDeps = {
  graphql: typeof import('graphql');
  yoga: typeof import('graphql-yoga');
  depthLimit: typeof import('@envelop/depth-limit');
  typeDefs: typeof import('../utils/generate-type-defs');
};

let cachedGraphQLDeps: GraphQLDeps | null = null;
let graphQLDepsPromise: Promise<GraphQLDeps> | null = null;

function getGraphQLDeps(): GraphQLDeps {
  if (!cachedGraphQLDeps) {
    throw new Error('GraphQL dependencies have not been initialized');
  }
  return cachedGraphQLDeps;
}

async function ensureGraphQLDeps(): Promise<GraphQLDeps> {
  if (cachedGraphQLDeps) return cachedGraphQLDeps;
  if (!graphQLDepsPromise) {
    graphQLDepsPromise = (async () => {
      const graphql = await import('graphql');
      setGraphQLRuntime(graphql);
      const yoga = await import('graphql-yoga');
      const depthLimit = await import('@envelop/depth-limit');
      const typeDefs = await import('../utils/generate-type-defs');
      cachedGraphQLDeps = { graphql, yoga, depthLimit, typeDefs };
      return cachedGraphQLDeps;
    })().catch((err) => {
      graphQLDepsPromise = null;
      throw err;
    });
  }
  return graphQLDepsPromise;
}

const COLOR = '\x1b[95m';
const RESET = '\x1b[0m';

type StagedGraphqlState = {
  tableDefCache: Map<string, TableGraphQLDef>;
  typeRegistry: Map<string, GraphQLObjectType>;
  queryableTableNames: Set<string>;
};

export interface GraphqlRuntimeStatus {
  schemaReady: boolean;
  lastReload?: {
    status: 'running' | 'ok' | 'degraded';
    startedAt: string;
    completedAt?: string;
    error?: string;
    mode?: string;
  };
}

function createGraphqlSecurityPlugins(
  graphql: typeof import('graphql'),
  depthLimit: typeof import('@envelop/depth-limit'),
  options: { isProduction: boolean; maxDepth: number },
) {
  const MAX_ALIASES = 30;
  const MAX_ROOT_FIELDS = 15;
  const MAX_SELECTION_NODES = 500;
  const { GraphQLError } = graphql;

  const securityRule = (context: any) => {
    let aliasCount = 0;
    let selectionCount = 0;
    return {
      OperationDefinition(node: any) {
        const rootSelections = node.selectionSet?.selections?.length ?? 0;
        if (rootSelections > MAX_ROOT_FIELDS) {
          context.reportError(
            new GraphQLError(
              `Query exceeds maximum allowed root fields (${MAX_ROOT_FIELDS}).`,
              { extensions: { code: 'GRAPHQL_COMPLEXITY_LIMIT' } },
            ),
          );
        }
      },
      Field(node: any) {
        selectionCount += 1;
        if (selectionCount > MAX_SELECTION_NODES) {
          context.reportError(
            new GraphQLError(
              `Query exceeds maximum allowed selection complexity (${MAX_SELECTION_NODES}).`,
              { extensions: { code: 'GRAPHQL_COMPLEXITY_LIMIT' } },
            ),
          );
        }
        if (node.alias) {
          aliasCount += 1;
          if (aliasCount > MAX_ALIASES) {
            context.reportError(
              new GraphQLError(
                `Query exceeds maximum allowed aliases (${MAX_ALIASES}).`,
                { extensions: { code: 'GRAPHQL_COMPLEXITY_LIMIT' } },
              ),
            );
          }
        }
        if (
          options.isProduction &&
          (node.name?.value === '__schema' || node.name?.value === '__type')
        ) {
          context.reportError(
            new GraphQLError('GraphQL introspection is disabled in production.', {
              extensions: { code: 'INTROSPECTION_DISABLED' },
            }),
          );
        }
      },
    };
  };

  return [
    depthLimit.useDepthLimit({ maxDepth: options.maxDepth }),
    {
      onValidate({ addValidationRule }: { addValidationRule: (rule: any) => void }) {
        addValidationRule(securityRule);
      },
    },
  ];
}

export class GraphqlService {
  private readonly logger = new Logger(`${COLOR}GraphQL${RESET}`);
  private yogaApp!: ReturnType<typeof CreateYogaFn>;
  private schema: GraphQLSchema | null = null;

  private tableDefCache = new Map<string, TableGraphQLDef>();
  private typeRegistry = new Map<string, GraphQLObjectType>();
  private queryableTableNames = new Set<string>();

  private pendingPayload: TCacheInvalidationPayload | null = null;
  private lastReload: GraphqlRuntimeStatus['lastReload'];
  private reloadChain: Promise<void> = Promise.resolve();
  private activated = false;
  private schemaDirty = true;

  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly dynamicResolver: DynamicResolver;
  private readonly eventEmitter: EventEmitter2;
  private readonly envService: EnvService;

  constructor(deps: {
    runtimeRegistryService: RuntimeRegistryService;
    dynamicResolver: DynamicResolver;
    eventEmitter: EventEmitter2;
    envService: EnvService;
  }) {
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.dynamicResolver = deps.dynamicResolver;
    this.eventEmitter = deps.eventEmitter;
    this.envService = deps.envService;
  }

  markSchemaDirty(payload?: TCacheInvalidationPayload): Promise<void> {
    this.schemaDirty = true;
    if (!this.activated) {
      this.schema = null;
      this.yogaApp = undefined as unknown as ReturnType<typeof CreateYogaFn>;
      this.tableDefCache.clear();
      this.typeRegistry.clear();
      this.queryableTableNames.clear();
      return Promise.resolve();
    }
    return this.reloadSchema(payload);
  }

  async ensureYogaApp(): Promise<ReturnType<typeof CreateYogaFn>> {
    this.activated = true;
    if (!this.schema || !this.yogaApp || this.schemaDirty) {
      await this.reloadSchema();
    }
    return this.yogaApp;
  }

  async ensureSchema(): Promise<GraphQLSchema | null> {
    this.activated = true;
    if (!this.schema || this.schemaDirty) {
      await this.reloadSchema();
    }
    return this.schema;
  }

  // Schema assembly reads `tableDefCache`/`typeRegistry` across several async
  // steps, so two overlapping reloads can leave one build holding a type object
  // the other has already replaced, producing a duplicate-named type at
  // construction time. Serializing reloads keeps each build self-consistent.
  reloadSchema(payload?: TCacheInvalidationPayload): Promise<void> {
    const next = this.reloadChain.then(
      () => this.runReload(payload),
      () => this.runReload(payload),
    );
    this.reloadChain = next.catch(() => {});
    return next;
  }

  private async runReload(payload?: TCacheInvalidationPayload): Promise<void> {
    const startedAt = new Date().toISOString();
    this.lastReload = { status: 'running', startedAt };
    try {
      const start = Date.now();
      logMemory(this.logger, 'graphql reload start', {
        table: payload?.table,
        scope: payload?.scope,
        ids: payload?.ids?.length ?? 0,
      });

      const metadata = this.runtimeRegistryService.requireMetadata();
      if (!metadata || metadata.tables.size === 0) {
        this.logger.warn(
          'Metadata not available, skipping GraphQL schema generation',
        );
        this.lastReload = {
          status: 'degraded',
          startedAt,
          completedAt: new Date().toISOString(),
          error: 'Metadata not available',
        };
        return;
      }

      const enabledDefs =
        this.runtimeRegistryService.getAllEnabledGraphqlDefinitions();
      const newQueryableNames = new Set<string>();
      for (const def of enabledDefs) {
        newQueryableNames.add(def.tableName);
      }

      const affectedTables = this.getAffectedTables(
        payload,
        newQueryableNames,
        metadata,
      );
      const hadPreviousSchema = Boolean(
        this.schema && this.tableDefCache.size > 0,
      );
      const isIncremental = affectedTables !== null && hadPreviousSchema;
      await ensureGraphQLDeps();
      let staged: StagedGraphqlState;
      if (isIncremental) {
        if (affectedTables.size === 0) {
          this.logger.log(
            `Schema unchanged (route-only change), skipping rebuild in ${Date.now() - start}ms`,
          );
          this.eventEmitter.emit(CACHE_EVENTS.GRAPHQL_LOADED);
          this.lastReload = {
            status: 'ok',
            startedAt,
            completedAt: new Date().toISOString(),
            mode: 'unchanged',
          };
          return;
        }
        // A GraphQLObjectType caches the fields it resolved, including the type
        // objects its relation fields point at. Rebuilding only the affected
        // tables would leave every referencing table holding the previous type
        // instance, so the rebuilt type and the stale reference both land in the
        // schema under one name. Rebuild the referencing tables as well.
        this.expandWithRelationDependents(affectedTables, metadata);
        staged = this.incrementalUpdate(
          metadata,
          newQueryableNames,
          affectedTables,
        );
      } else {
        staged = this.fullBuild(metadata, newQueryableNames);
      }

      await this.assembleAndRegisterSchema(staged);

      const rebuildMode = isIncremental
        ? `incremental:${affectedTables.size}`
        : `full:${this.queryableTableNames.size}`;
      this.logger.log(
        `${isIncremental ? `Incremental update (${affectedTables.size} tables)` : `Full build (${this.queryableTableNames.size} types)`} in ${Date.now() - start}ms`,
      );
      logMemory(this.logger, 'graphql reload done', {
        table: payload?.table,
        scope: payload?.scope,
        ids: payload?.ids?.length ?? 0,
        rebuildMode,
        durationMs: Date.now() - start,
        tableDefCacheSize: this.tableDefCache.size,
        typeRegistrySize: this.typeRegistry.size,
      });
      this.eventEmitter.emit(CACHE_EVENTS.GRAPHQL_LOADED);
      this.lastReload = {
        status: 'ok',
        startedAt,
        completedAt: new Date().toISOString(),
        mode: rebuildMode,
      };
    } catch (error) {
      const message = getErrorMessage(error);
      this.lastReload = {
        status: 'degraded',
        startedAt,
        completedAt: new Date().toISOString(),
        error: message,
      };
      this.logger.error(`Failed to reload GraphQL schema: ${message}`);
      throw error;
    }
  }

  private getAffectedTables(
    payload: TCacheInvalidationPayload | undefined,
    newQueryableNames: Set<string>,
    metadata: any,
  ): Set<string> | null {
    if (!payload || payload.scope !== 'partial') return null;

    const queryableChanged =
      newQueryableNames.size !== this.queryableTableNames.size ||
      [...newQueryableNames].some((n) => !this.queryableTableNames.has(n)) ||
      [...this.queryableTableNames].some((n) => !newQueryableNames.has(n));
    if (queryableChanged) return null;

    const isMetadata = [
      'enfyra_table',
      'enfyra_column',
      'enfyra_relation',
    ].includes(payload.table);

    if (!isMetadata) {
      return new Set();
    }

    const affected = new Set<string>(payload.affectedTables || []);

    if (payload.ids?.length) {
      const wanted = new Set(payload.ids.map((id: any) => String(id)));
      if (payload.table === 'enfyra_table') {
        for (const [name, table] of metadata.tables) {
          const tid = String(table._id ?? table.id);
          if (wanted.has(tid)) {
            affected.add(name);
          }
        }
      } else if (payload.table === 'enfyra_column') {
        for (const [name, table] of metadata.tables) {
          const cols = Array.isArray(table.columns) ? table.columns : [];
          if (cols.some((col: any) => wanted.has(String(col?._id ?? col?.id)))) {
            affected.add(name);
          }
        }
      } else if (payload.table === 'enfyra_relation') {
        for (const [name, table] of metadata.tables) {
          const rels = Array.isArray(table.relations) ? table.relations : [];
          for (const rel of rels) {
            if (wanted.has(String(rel?._id ?? rel?.id))) {
              affected.add(name);
              if (rel.targetTableName) affected.add(rel.targetTableName);
            }
          }
        }
      }
    }

    if (affected.size === 0) return null;
    return affected;
  }

  private expandWithRelationDependents(
    affected: Set<string>,
    metadata: any,
  ): void {
    let added = true;
    while (added) {
      added = false;
      for (const [name, table] of metadata.tables) {
        if (affected.has(name)) continue;
        const relations = Array.isArray(table.relations) ? table.relations : [];
        if (
          relations.some(
            (rel: any) =>
              rel?.targetTableName && affected.has(rel.targetTableName),
          )
        ) {
          affected.add(name);
          added = true;
        }
      }
    }
  }

  private fullBuild(
    metadata: any,
    queryableTableNames: Set<string>,
  ): StagedGraphqlState {
    const tableDefCache = new Map<string, TableGraphQLDef>();
    const typeRegistry = new Map<string, GraphQLObjectType>();

    const { graphql, typeDefs } = getGraphQLDeps();
    const { buildTableGraphQLDef, buildStubType } = typeDefs;
    const allTables: any[] = Array.from(metadata.tables.values());

    for (const table of allTables) {
      if (!queryableTableNames.has(table.name)) continue;
      const def = buildTableGraphQLDef(
        table,
        queryableTableNames,
        typeRegistry,
        graphql,
      );
      if (!def) continue;
      tableDefCache.set(table.name, def);
      typeRegistry.set(table.name, def.type);
    }

    const allStubs = new Set<string>();
    for (const def of tableDefCache.values()) {
      for (const stub of def.referencedStubs) {
        if (!typeRegistry.has(stub)) allStubs.add(stub);
      }
    }
    for (const stubName of allStubs) {
      const stubType = buildStubType(stubName, graphql);
      typeRegistry.set(stubName, stubType);
    }

    return {
      tableDefCache,
      typeRegistry,
      queryableTableNames: new Set(queryableTableNames),
    };
  }

  private incrementalUpdate(
    metadata: any,
    queryableTableNames: Set<string>,
    affectedTables: Set<string>,
  ): StagedGraphqlState {
    const { graphql, typeDefs } = getGraphQLDeps();
    const { buildTableGraphQLDef, buildStubType } = typeDefs;
    const tableDefCache = new Map(this.tableDefCache);
    const typeRegistry = new Map(this.typeRegistry);

    for (const tableName of affectedTables) {
      const tableData = metadata.tables.get(tableName);
      if (!tableData || !queryableTableNames.has(tableName)) {
        tableDefCache.delete(tableName);
        typeRegistry.delete(tableName);
        continue;
      }

      const def = buildTableGraphQLDef(
        tableData,
        queryableTableNames,
        typeRegistry,
        graphql,
      );
      if (!def) {
        tableDefCache.delete(tableName);
        typeRegistry.delete(tableName);
        continue;
      }

      tableDefCache.set(tableName, def);
      typeRegistry.set(tableName, def.type);
    }

    const allStubs = new Set<string>();
    for (const def of tableDefCache.values()) {
      for (const stub of def.referencedStubs) {
        if (!typeRegistry.has(stub)) allStubs.add(stub);
      }
    }
    for (const stubName of allStubs) {
      const stubType = buildStubType(stubName, graphql);
      typeRegistry.set(stubName, stubType);
    }

    return {
      tableDefCache,
      typeRegistry,
      queryableTableNames: new Set(queryableTableNames),
    };
  }

  private async assembleAndRegisterSchema(
    staged: StagedGraphqlState,
  ): Promise<void> {
    const queryFields: Record<string, NonNullable<TableGraphQLDef['queryField']>> = {};
    const mutationFields: TableGraphQLDef['mutationFields'] = {};

    for (const [tableName, def] of staged.tableDefCache) {
      if (def.queryField) {
        queryFields[tableName] = {
          ...def.queryField,
          resolve: async (parent, args, ctx, info) => {
            return await this.dynamicResolver.dynamicResolver(
              tableName,
              args,
              ctx,
              info,
            );
          },
        };
      }

      for (const [mutName, mutDef] of Object.entries(def.mutationFields)) {
        mutationFields[mutName] = {
          ...mutDef,
          resolve: async (parent, args, ctx, info) => {
            return await this.dynamicResolver.dynamicMutationResolver(
              mutName,
              args,
              ctx,
              info,
            );
          },
        };
      }
    }

    const { graphql, yoga, depthLimit, typeDefs } = getGraphQLDeps();
    const { GraphQLObjectType, GraphQLSchema } = graphql;
    const { MetaResultType, GraphQLJSON } = typeDefs.getSharedGraphQLTypes(graphql);
    const queryType = new GraphQLObjectType({
      name: 'Query',
      fields:
        Object.keys(queryFields).length > 0
          ? queryFields
          : { _empty: { type: GraphQLJSON } },
    });

    const mutationType = new GraphQLObjectType({
      name: 'Mutation',
      fields:
        Object.keys(mutationFields).length > 0
          ? mutationFields
          : { _empty: { type: GraphQLJSON } },
    });

    const types = [...staged.typeRegistry.values(), MetaResultType];

    const nextSchema = new GraphQLSchema({
      query: queryType,
      mutation: mutationType,
      types,
    });

    const isProduction = this.envService.isProd;
    const maxDepth = this.runtimeRegistryService.getMaxQueryDepth();
    const nextYogaApp = yoga.createYoga({
      schema: nextSchema,
      graphqlEndpoint: '/graphql',
      graphiql: !isProduction,
      plugins: createGraphqlSecurityPlugins(graphql, depthLimit, {
        isProduction,
        maxDepth,
      }),
    });

    this.tableDefCache = staged.tableDefCache;
    this.typeRegistry = staged.typeRegistry;
    this.queryableTableNames = staged.queryableTableNames;
    this.schema = nextSchema;
    this.yogaApp = nextYogaApp;
    this.activated = true;
    this.schemaDirty = false;
  }

  async onSettingChanged() {
    if (!this.schema) return;
    const startedAt = new Date().toISOString();
    this.lastReload = { status: 'running', startedAt, mode: 'settingGraphql' };
    try {
      const isProduction = this.envService.isProd;
      const maxDepth = this.runtimeRegistryService.getMaxQueryDepth();
      const { graphql, yoga, depthLimit } = await ensureGraphQLDeps();
      this.yogaApp = yoga.createYoga({
        schema: this.schema,
        graphqlEndpoint: '/graphql',
        graphiql: !isProduction,
        plugins: createGraphqlSecurityPlugins(graphql, depthLimit, {
          isProduction,
          maxDepth,
        }),
      });
      this.lastReload = {
        status: 'ok',
        startedAt,
        completedAt: new Date().toISOString(),
        mode: 'settingGraphql',
      };
    } catch (error) {
      const message = getErrorMessage(error);
      this.lastReload = {
        status: 'degraded',
        startedAt,
        completedAt: new Date().toISOString(),
        error: message,
        mode: 'settingGraphql',
      };
      this.logger.error(`Failed to refresh GraphQL Yoga app: ${message}`);
      throw error;
    }
  }

  getStatus(): GraphqlRuntimeStatus {
    return {
      schemaReady: !!this.schema,
      ...(this.lastReload ? { lastReload: { ...this.lastReload } } : {}),
    };
  }

  getSchemaSdl(): string {
    if (!this.schema) {
      throw new Error('Schema not built yet');
    }
    return getGraphQLDeps().graphql.printSchema(this.schema);
  }

  getYogaApp() {
    return this.yogaApp;
  }

  getSchema() {
    return this.schema;
  }
}
