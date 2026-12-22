import { BadRequestException } from '../../../domain/exceptions';
import type { AuthenticationService } from '../../../domain/auth';
import { throwGqlError } from '../utils/throw-error';
import { convertFieldNodesToFieldPicker } from '../utils/field-string-converter';
import type { GraphQLResolveInfo } from 'graphql';
import { getGraphQLRuntime } from '../utils/graphql-runtime';
import { runWithIoAbortSignal } from '@enfyra/kernel';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { DynamicContextFactory } from '../../../shared/services';
import { logStore } from '../../../shared/log-store';
import { recordSystemError } from '../../../shared/runtime-log-buffer';
import type { GraphqlMutationArguments, GraphqlQueryArguments, GraphqlResolverContext } from '../types/graphql-resolver.types';
import type { TAuthenticatedUser } from '../../../shared/types/authenticated-user.types';
import { RepoRegistryService } from '../../../engines/cache';
import { isMetadataTable } from '../../../shared/utils/cache-events.constants';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import {
  hasGraphqlOperationAccess,
  type GraphqlOperationName,
} from '../utils/graphql-access.util';
import type { GuardEvaluatorService } from '../../../engines/cache/services/guard-evaluator.service';
import type { GuardAlertService } from '../../../engines/cache/services/guard-alert.service';
import type { GuardEvalContext, GuardPosition } from '../../../engines/cache/types/guard.types';
import type { MutationBodyValidationService } from '../../dynamic-api/services/mutation-body-validation.service';

const RESOLVER_TIMEOUT_MS = 30000;

interface MainRepo {
  find(options?: Record<string, unknown>): Promise<unknown>;
  create(options: { data: unknown }): Promise<unknown>;
  update(options: { id: unknown; data: unknown }): Promise<unknown>;
  delete(options: { id: unknown }): Promise<unknown>;
}

export class DynamicResolver {
  private readonly repoRegistryService: RepoRegistryService;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly dynamicContextFactory: DynamicContextFactory;
  private readonly authenticationService: AuthenticationService;
  private readonly guardEvaluatorService: GuardEvaluatorService;
  private readonly guardAlertService: GuardAlertService;
  private readonly mutationBodyValidationService: MutationBodyValidationService;

  constructor(deps: {
    repoRegistryService: RepoRegistryService;
    runtimeRegistryService: RuntimeRegistryService;
    dynamicContextFactory: DynamicContextFactory;
    authenticationService: AuthenticationService;
    guardEvaluatorService: GuardEvaluatorService;
    guardAlertService: GuardAlertService;
    mutationBodyValidationService: MutationBodyValidationService;
  }) {
    this.repoRegistryService = deps.repoRegistryService;
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.authenticationService = deps.authenticationService;
    this.dynamicContextFactory = deps.dynamicContextFactory;
    this.guardEvaluatorService = deps.guardEvaluatorService;
    this.guardAlertService = deps.guardAlertService;
    this.mutationBodyValidationService = deps.mutationBodyValidationService;
  }

  async dynamicResolver(
    tableName: string,
    args: GraphqlQueryArguments,
    context: GraphqlResolverContext,
    info: GraphQLResolveInfo,
  ) {
    const { mainTable, user } = await this.middleware(
      tableName,
      'QUERY',
      context,
    );
    const selections = (info.fieldNodes ?? []).flatMap((node) => node.selectionSet?.selections ?? []);
    const fullFieldPicker = convertFieldNodesToFieldPicker(selections, [], info.fragments, info.variableValues);
    const fieldPicker = fullFieldPicker
      .filter((f) => f.startsWith('data.'))
      .map((f) => f.replace(/^data\./, ''));
    const metaPicker = fullFieldPicker
      .filter((f) => f.startsWith('meta.'))
      .map((f) => f.replace(/^meta\./, ''));
    await this.authorizeSelectedRelations(
      mainTable.name,
      fieldPicker,
      context,
      user,
    );
    const sanitizedLimit = this.sanitizeGraphqlLimit(args.limit);
    const handlerCtx = this.dynamicContextFactory.createGraphql({
      ...(context.request !== undefined ? { request: context.request } : {}),
      user: user ?? null,
      body: {},
      params: {},
      args: {
        fields: fieldPicker.join(','),
        filter: args.filter,
        page: args.page,
        limit: sanitizedLimit,
        meta: metaPicker.join(','),
        sort: args.sort,
      },
      query: {
        fields: fieldPicker.join(','),
        filter: args.filter,
        page: args.page,
        limit: sanitizedLimit,
        meta: metaPicker.join(','),
        sort: args.sort,
      },
    });
    handlerCtx.$repos = this.repoRegistryService.createReposProxy(
      handlerCtx,
      mainTable?.name,
    );
    try {
      const mainRepo = handlerCtx.$repos.main as MainRepo;
      const result = await this.runWithTimeout(() => mainRepo.find());
      return this.sanitizeResult(result, mainTable?.name);
    } catch (error) {
      if (error instanceof getGraphQLRuntime().GraphQLError) throw error;
      const correlationId = logStore.getStore()?.correlationId;
      this.reportResolverError(error, {
        operation: 'QUERY',
        tableName: mainTable?.name ?? tableName,
        ...(correlationId !== undefined ? { correlationId } : {}),
      });
      throwGqlError('SCRIPT_ERROR', this.formatPublicResolverError(error));
    }
  }

  async dynamicMutationResolver(
    mutationName: string,
    args: GraphqlMutationArguments,
    context: GraphqlResolverContext,
    _info: GraphQLResolveInfo,
  ) {
    let operation: string | undefined;
    let tableName: string | undefined;
    try {
      const match = mutationName.match(/^(create|update|delete)_(.+)$/);
      operation = match?.[1];
      tableName = match?.[2];
      if (!operation || !tableName) {
        throw new BadRequestException(`Invalid mutation name: ${mutationName}`);
      }
      const graphqlOperation = operation === 'create' ? 'CREATE' : operation === 'update' ? 'UPDATE' : 'DELETE';
      const { user } = await this.middleware(
        tableName,
        graphqlOperation,
        context,
      );
      const mutationBody =
        operation === 'delete'
          ? {}
          : (
              await this.mutationBodyValidationService.validate({
                tableName,
                mode: operation === 'create' ? 'create' : 'update',
                body: args.input || {},
                user,
                ...(args.id !== undefined && args.id !== null
                  ? { recordId: args.id }
                  : {}),
              })
            ).body;
      const handlerCtx = this.dynamicContextFactory.createGraphql({
        ...(context.request !== undefined ? { request: context.request } : {}),
        user: user ?? null,
        body: mutationBody,
        params: { id: args.id },
      });
      handlerCtx.$repos = this.repoRegistryService.createReposProxy(
        handlerCtx,
        tableName,
      );
      const mainRepo = handlerCtx.$repos.main as MainRepo;
      const runMutation = (): Promise<unknown> => {
        switch (operation) {
          case 'create':
            return mainRepo.create({ data: handlerCtx.$body });
          case 'update':
            return mainRepo.update({
              id: handlerCtx.$params.id,
              data: handlerCtx.$body,
            });
          case 'delete':
            return mainRepo
              .delete({ id: handlerCtx.$params.id })
              .then(() => `Delete id ${handlerCtx.$params.id} successfully`);
          default:
            throw new BadRequestException(`Unsupported operation: ${operation}`);
        }
      };
      const result: unknown = await this.runWithTimeout(runMutation);
      if (result && typeof result === 'object' && 'data' in result && Array.isArray(result.data)) {
        return this.sanitizeResult(result.data[0], tableName);
      }
      return this.sanitizeResult(result, tableName);
    } catch (error) {
      if (error instanceof getGraphQLRuntime().GraphQLError) throw error;
      const correlationId = logStore.getStore()?.correlationId;
      this.reportResolverError(error, {
        operation: operation ? operation.toUpperCase() : mutationName,
        tableName: tableName ?? mutationName,
        ...(correlationId !== undefined ? { correlationId } : {}),
      });
      throwGqlError('MUTATION_ERROR', this.formatPublicResolverError(error));
    }
  }

  private async middleware(
    mainTableName: string,
    operation: GraphqlOperationName,
    context: GraphqlResolverContext,
  ) {
    if (!mainTableName) {
      throwGqlError('400', 'Missing table name');
    }

    if (isMetadataTable(mainTableName)) {
      throwGqlError(
        '403',
        `Metadata table "${mainTableName}" is not accessible via GraphQL. Use REST API instead.`,
      );
    }

    const definition =
      this.runtimeRegistryService.getGraphqlDefinitionForTable(mainTableName);
    if (!definition?.isEnabled) {
      throwGqlError(
        '404',
        `GraphQL is not enabled for table: ${mainTableName}`,
      );
    }

    const isPublic = definition.publicOperations.includes(operation);

    // pre_auth GQL guards: IP allow/block + rate by IP/operation. Runs before
    // authenticate() so anonymous callers are also throttled/blocked.
    await this.runGqlGuards(
      'pre_auth',
      mainTableName,
      operation,
      context,
      null,
    );

    const requestAuth = context.auth;
    const user = requestAuth?.user ?? (await this.authenticate(context));
    const resolvedUser =
      user ?? (isPublic ? null : this.throwAuthenticationRequired());

    // post_auth GQL guards: rate by user. Runs after the user is resolved but
    // before the GraphQL operation permission check.
    await this.runGqlGuards(
      'post_auth',
      mainTableName,
      operation,
      context,
      resolvedUser,
    );

    const access = hasGraphqlOperationAccess({
      definition,
      operation,
      user: resolvedUser,
    });
    if (!access.allowed) {
      throwGqlError('403', 'Forbidden');
    }

    return {
      user: resolvedUser,
      mainTable: { name: mainTableName },
    };
  }

  private sanitizeGraphqlLimit(limit: unknown): unknown {
    if (limit === undefined || limit === null) return limit;
    const numeric = Number(limit);
    if (!Number.isInteger(numeric) || numeric < -1) {
      throwGqlError('400', 'limit must be an integer >= -1');
    }
    if (numeric > 1000) return 1000;
    return numeric;
  }

  private formatPublicResolverError(error: unknown): string {
    const statusCode =
      error && typeof error === 'object' && 'statusCode' in error
        ? Number((error as { statusCode?: unknown }).statusCode)
        : undefined;
    if (
      statusCode !== undefined &&
      ((statusCode >= 400 && statusCode < 500) || statusCode === 504)
    ) {
      return getErrorMessage(error);
    }
    return 'Unexpected error.';
  }

  private async authorizeSelectedRelations(
    rootTableName: string,
    fieldPicker: string[],
    context: GraphqlResolverContext,
    user: TAuthenticatedUser | null,
  ): Promise<void> {
    const authorizedTargets = new Set<string>([rootTableName]);
    for (const path of fieldPicker) {
      const segments = path.split('.').filter(Boolean);
      if (segments.length <= 1) continue;
      let currentTable = rootTableName;
      for (let i = 0; i < segments.length - 1; i += 1) {
        const segment = segments[i]!;
        const tableMeta = this.runtimeRegistryService.lookupTableByName(currentTable);
        const rel = tableMeta?.relations?.find(
          (item: any) => item.propertyName === segment,
        );
        const targetTable = rel?.targetTableName ?? rel?.targetTable;
        if (!targetTable) break;
        const remainingLeaf = segments[i + 1];
        const isIdOnlyStub =
          i === segments.length - 2 &&
          (remainingLeaf === 'id' || remainingLeaf === '_id');
        if (!isIdOnlyStub && !authorizedTargets.has(targetTable)) {
          const def =
            this.runtimeRegistryService.getGraphqlDefinitionForTable(targetTable);
          if (def?.isEnabled) {
            await this.runGqlGuards('pre_auth', targetTable, 'QUERY', context, null);
            await this.runGqlGuards('post_auth', targetTable, 'QUERY', context, user);
            const access = hasGraphqlOperationAccess({
              definition: def,
              operation: 'QUERY',
              user,
            });
            if (!access.allowed) {
              throwGqlError(
                '403',
                `Forbidden: GraphQL QUERY access denied for related table "${targetTable}"`,
              );
            }
          }
          authorizedTargets.add(targetTable);
        }
        currentTable = targetTable;
      }
    }
  }

  /**
   * Run GraphQL guards for a given position. pre_auth runs before
   * authenticate() (IP allow/block, rate by IP/operation); post_auth runs
   * after the user is resolved (rate by user). Rejects are mapped to
   * GraphQLError with extensions { code, statusCode, details, headers } so the
   * 404/401/403/429 semantics are preserved inside the resolver.
   */
  private async runGqlGuards(
    position: GuardPosition,
    mainTableName: string,
    operation: GraphqlOperationName,
    context: GraphqlResolverContext,
    user: TAuthenticatedUser | null,
  ): Promise<void> {
    const guards = this.runtimeRegistryService.getGuardsForGraphql(
      position,
      mainTableName,
      operation,
    );
    if (guards.length === 0) return;

    const clientIp = context.clientIp || 'unknown';
    const requestUserId = user?.id ?? user?._id ?? null;

    const evalCtx: GuardEvalContext = {
      clientIp,
      routePath: '/graphql',
      tableName: mainTableName,
      operation,
      targetType: 'graphql',
      userId:
        position === 'post_auth' && requestUserId != null
          ? String(requestUserId)
          : null,
    };

    for (const guard of guards) {
      const { reject } = await this.guardEvaluatorService.evaluateGuard(
        guard,
        evalCtx,
      );

      if (reject) {
        const scope =
          'reason' in reject.details && reject.details.reason === 'rate_limit'
            ? reject.details.scope
            : 'ip';
        const scopeKey =
          scope === 'ip'
            ? clientIp
            : scope === 'user'
              ? evalCtx.userId || 'anonymous'
              : scope === 'operation'
                ? `${mainTableName}:${operation}`
                : '/graphql';
        this.guardAlertService.recordAlert({
          scope,
          scopeKey,
          routePath: '/graphql',
          method: operation,
          errorCode: reject.errorCode,
          guardName: guard.name,
        });

        const extensions: Record<string, unknown> = {
          code: reject.errorCode,
          statusCode: reject.statusCode,
          details: reject.details,
        };
        if (reject.headers) {
          extensions.headers = reject.headers;
        }
        const { GraphQLError } = getGraphQLRuntime();
        throw new GraphQLError(reject.message, { extensions });
      }
    }
  }

  private throwAuthenticationRequired(): never {
    return throwGqlError('401', 'Authentication required');
  }

  private async authenticate(context: GraphqlResolverContext) {
    const requestAuth = context.auth;
    if (requestAuth) return requestAuth.user;

    try {
      const headers = context.request?.headers;
      const authenticated = await this.authenticationService.authenticate({
        ...(headers !== undefined ? { headers } : {}),
        allowAnonymous: false,
      });
      return authenticated?.user ?? null;
    } catch (error) {
      if (error && typeof error === 'object' && 'statusCode' in error && error.statusCode === 401) {
        throwGqlError('401', 'Unauthorized');
      }
      throw error;
    }
  }

  private async runWithTimeout<T>(
    fn: () => Promise<T>,
    timeoutMs = RESOLVER_TIMEOUT_MS,
  ): Promise<T> {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        const timeoutError = new Error(
          `GraphQL operation timed out after ${timeoutMs}ms`,
        ) as Error & { statusCode?: number; code?: string };
        timeoutError.statusCode = 504;
        timeoutError.code = 'GRAPHQL_TIMEOUT';
        controller.abort(timeoutError);
        reject(timeoutError);
      }, timeoutMs);
      timer.unref?.();
    });
    const operationPromise = Promise.resolve().then(
      () => runWithIoAbortSignal(controller.signal, fn) as Promise<T>,
    );
    operationPromise.catch(() => {});
    try {
      return await Promise.race([operationPromise, timeoutPromise]);
    } finally {
      clearTimeout(timer);
    }
  }

  private reportResolverError(
    error: unknown,
    meta: { operation: string; tableName: string; correlationId?: string },
  ): void {
    const statusCode =
      error &&
      typeof error === 'object' &&
      'statusCode' in error &&
      typeof error.statusCode === 'number'
        ? error.statusCode
        : undefined;
    if (statusCode !== undefined && statusCode < 500) {
      return;
    }
    const code =
      error &&
      typeof error === 'object' &&
      'code' in error &&
      typeof error.code === 'string'
        ? error.code
        : undefined;
    recordSystemError(getErrorMessage(error), {
      component: 'GraphQL',
      sourceKind: 'graphql',
      operation: meta.operation,
      tableName: meta.tableName,
      ...(meta.correlationId !== undefined
        ? { correlationId: meta.correlationId }
        : {}),
      ...(statusCode !== undefined ? { statusCode } : {}),
      ...(code !== undefined ? { code } : {}),
      stack: error instanceof Error ? error.stack : undefined,
    });
  }

  private sanitizeResult(
    result: unknown,
    _tableName?: string,
    seen = new WeakMap<object, unknown>(),
  ): unknown {
    if (result === null || typeof result !== 'object') {
      return result;
    }
    if (result instanceof Date) {
      return result.toISOString();
    }
    if (
      Buffer.isBuffer(result) ||
      ArrayBuffer.isView(result) ||
      result instanceof ArrayBuffer
    ) {
      return result;
    }
    if (seen.has(result)) {
      return seen.get(result);
    }
    seen.set(result, result);
    if (Array.isArray(result)) {
      let copy: unknown[] | null = null;
      for (let i = 0; i < result.length; i++) {
        const item = result[i];
        const next = this.sanitizeResult(item, undefined, seen);
        if (copy) {
          copy.push(next);
        } else if (next !== item) {
          copy = result.slice(0, i);
          copy.push(next);
        }
      }
      const out = copy ?? result;
      seen.set(result, out);
      return out;
    }
    const proto = Object.getPrototypeOf(result);
    if (proto !== Object.prototype && proto !== null) {
      const maybeIso = (result as { toISOString?: unknown }).toISOString;
      const out =
        typeof maybeIso === 'function'
          ? (maybeIso as () => string).call(result)
          : result;
      seen.set(result, out);
      return out;
    }
    const source = result as Record<string, unknown>;
    const keys = Object.keys(source);
    let copy: Record<string, unknown> | null = null;
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i]!;
      const value = source[key];
      const next = this.sanitizeResult(value, undefined, seen);
      if (copy) {
        copy[key] = next;
      } else if (next !== value) {
        copy = {};
        for (let j = 0; j < i; j++) {
          const prevKey = keys[j]!;
          copy[prevKey] = source[prevKey];
        }
        copy[key] = next;
      }
    }
    const out = copy ?? result;
    seen.set(result, out);
    return out;
  }
}
