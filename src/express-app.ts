/**
 * Express app assembly — thin facade.
 *
 * Middleware grouping lives in `src/http/pipelines/middleware-pipelines.ts`.
 * Route mounting order and pipeline order are still defined here explicitly.
 */
import express from 'express';
import qs from 'qs';
import type { AwilixContainer } from 'awilix';
import type { NextFunction, Response } from 'express';
import { buildRequestScope, type Cradle } from './container';
import { globalExceptionMiddleware } from './domain/exceptions';

import { bodyParserMiddleware } from './http/middlewares/body-parser.middleware';
import { corsOriginMiddleware } from './http/middlewares/cors-origin.middleware';
import { dynamicInterceptorBegin } from './http/middlewares/dynamic-interceptor.middleware';
import {
  pipelinePreRouting,
  pipelineGuardsAuth,
  pipelineRequestHandling,
  pipelineTail,
} from './http/pipelines/middleware-pipelines';

import { registerAuthRoutes } from './http/routes/auth.routes';
import { registerOAuthRoutes } from './http/routes/oauth.routes';
import { registerAdminRoutes } from './http/routes/admin.routes';
import { registerMetadataRoutes } from './http/routes/metadata.routes';
import { registerExtensionRoutes } from './http/routes/extension.routes';
import { registerAssetsRoutes } from './http/routes/assets.routes';
import { registerFileRoutes } from './http/routes/file.routes';
import { registerFolderRoutes } from './http/routes/folder.routes';
import { registerGraphqlSchemaRoutes } from './http/routes/graphql-schema.routes';
import { registerPackageRoutes } from './http/routes/package.routes';
import { registerMeRoutes } from './http/routes/me.routes';
import { registerDynamicRoutes } from './http/routes/dynamic.routes';
import { registerReadinessRoute } from './http/routes/readiness.routes';
import { DebugTrace } from './shared/utils/debug-trace.util';
import { resolveClientIpFromRequest } from './shared/utils/client-ip.util';
import type { RuntimeRequest } from './http/types/request-context.types';
import { createNativeRouteRegistrar } from './http/utils/native-route-binding.util';

export function disposeRequestScopeOnResponse(
  req: RuntimeRequest,
  res: Response,
): void {
  let disposed = false;
  const dispose = () => {
    if (disposed) return;
    disposed = true;
    Promise.resolve(req.scope?.dispose?.()).catch((error) => {
      console.error('Request scope dispose failed:', error);
    });
  };
  res.once('finish', dispose);
  res.once('close', dispose);
}

export function buildExpressApp(container: AwilixContainer<Cradle>, isStartupComplete: () => boolean = () => true) {
  const app = express();
  const c = container.cradle;
  registerReadinessRoute(app, () => isStartupComplete() && !c.runtimeSchemaActivationGateService.isBlocked());
  app.set('query parser', (str: string) => {
    if (!str) return {};
    return qs.parse(str, {
      allowPrototypes: false,
      depth: 10,
      parameterLimit: 1000,
      strictNullHandling: false,
      arrayLimit: 200,
    });
  });

  // ── Foundation ────────────────────────────────────────────────────
  app.use(corsOriginMiddleware(c.runtimeRegistryService));
  app.use(bodyParserMiddleware(c.runtimeRegistryService));

  // ── Request scope + debug trace ──────────────────────────────────
  app.use((req: RuntimeRequest, res: Response, next: NextFunction) => {
    const start = performance.now();
    req._perfStart = start;
    const hasQueryString =
      typeof req.url === 'string' && req.url.indexOf('?') !== -1;
    const parsedQuery = hasQueryString ? req.query : {};
    Object.defineProperty(req, 'query', {
      value: parsedQuery,
      writable: true,
      configurable: true,
      enumerable: true,
    });
    const debugMode = parsedQuery?.debugMode === 'true';
    if (debugMode) {
      req._debug = new DebugTrace();
      req._debug.dur('mw_scope_create', start);
    }
    req.scope = buildRequestScope(container, req, res);
    disposeRequestScopeOnResponse(req, res);
    next();
  });

  // ── Activation gate (503 while schema reload pending) ─────────────
  app.use((_req, res, next) => {
    if (isStartupComplete() && !c.runtimeSchemaActivationGateService.isBlocked()) {
      next();
      return;
    }
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Retry-After', '1');
    res.status(503).json({
      code: 'RUNTIME_NOT_READY',
      message: 'Runtime is not ready; retry after startup or schema activation completes',
    });
  });

  // ── Metrics (runWithQueryContext) ─────────────────────────────────
  app.use((req: RuntimeRequest, res: Response, next: NextFunction) => {
    const startedAt = performance.now();
    res.on('finish', () => {
      const matchedRoute =
        req.routeData?.path ||
        (typeof req.route?.path === 'string' ? req.route.path : undefined);
      const route =
        matchedRoute || (req.path === '/graphql' ? '/graphql' : '__unmatched__');
      c.runtimeMetricsCollectorService.recordRequest({
        method: req.method,
        route,
        statusCode: res.statusCode,
        durationMs: performance.now() - startedAt,
      });
    });
    if (
      typeof c.runtimeMetricsCollectorService.getQueryContext === 'function' &&
      c.runtimeMetricsCollectorService.getQueryContext() === 'runtime'
    ) {
      next();
      return;
    }
    c.runtimeMetricsCollectorService.runWithQueryContext('runtime', async () => next()).catch(next);
  });

  // ── Pipelines (order matters — see skill `enfyra-http-pipeline`) ──
  for (const mw of pipelinePreRouting(c, container)) app.use(mw);
  for (const mw of pipelineGuardsAuth(c)) app.use(mw);
  for (const mw of pipelineRequestHandling(c, container)) app.use(mw);

  // ── Built-in routes ───────────────────────────────────────────────
  const beforeNative = dynamicInterceptorBegin(c.executorEngineService, c.runtimeScriptRepairService, c.dynamicCancellationService);
  const nativeRoutes = createNativeRouteRegistrar(app, beforeNative);
  registerAuthRoutes(nativeRoutes, container);
  registerOAuthRoutes(nativeRoutes, container);
  registerAdminRoutes(nativeRoutes, container);
  registerMetadataRoutes(nativeRoutes, container);
  registerExtensionRoutes(nativeRoutes, container);
  registerAssetsRoutes(nativeRoutes, container);
  registerFileRoutes(nativeRoutes, container);
  registerFolderRoutes(nativeRoutes, container);
  registerGraphqlSchemaRoutes(nativeRoutes, container);
  registerPackageRoutes(nativeRoutes, container);
  registerMeRoutes(nativeRoutes, container);

  // ── GraphQL ───────────────────────────────────────────────────────
  c.graphqlService.getYogaApp();
  app.use('/graphql', beforeNative, (req: RuntimeRequest, res: Response) => {
    const yogaApp = c.graphqlService.getYogaApp();
    return yogaApp(req, res, {
      clientIp: resolveClientIpFromRequest(req),
      auth: req.auth ?? null,
    });
  });

  // ── Dynamic catch-all ─────────────────────────────────────────────
  registerDynamicRoutes(app, container);

  // ── Tail ──────────────────────────────────────────────────────────
  for (const mw of pipelineTail()) app.use(mw);
  app.use(globalExceptionMiddleware);

  return app;
}
