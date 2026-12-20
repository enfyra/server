import { Response, NextFunction } from 'express';
import { RepoRegistryService, RateLimitService } from '../../engines/cache';
import { UploadFileHelper } from '../../shared/helpers';
import { FlowService } from '../../modules/flow';
import { resolveClientIpFromRequest } from '../../shared/utils/client-ip.util';
import { DynamicContextFactory } from '../../shared/services';
import { matchRouteInRoutes } from '../../shared/utils/route-match.util';
import { resolveRouteMethodConfig } from '../../shared/utils/route-operation.util';
import { clearRawBody } from '../utils/raw-body-capture.util';
import type { RuntimeRegistryService } from '../../engines/cache/services/runtime-registry.service';

export const MATERIALIZED_CONTEXT = Symbol('enfyra.materializedContext');

export function hasMaterializedContext(routeData: any): boolean {
  if (!routeData || typeof routeData !== 'object') return false;
  if (routeData[MATERIALIZED_CONTEXT] === true) return true;
  const desc = Object.getOwnPropertyDescriptor(routeData, 'context');
  return Boolean(desc && 'value' in desc && desc.value !== undefined);
}

export function routeDetectMiddleware(
  runtimeRegistryService: RuntimeRegistryService,
  repoRegistryService: RepoRegistryService,
  uploadFileHelper: UploadFileHelper,
  rateLimitService: RateLimitService,
  flowService: FlowService,
  dynamicContextFactory: DynamicContextFactory,
) {
  return async (req: any, res: Response, next: NextFunction) => {
    const method = req.method;
    const path = req.path || req.url?.split('?')[0] || '/';
    const matchedRoute =
      typeof runtimeRegistryService.matchRoute === 'function'
        ? runtimeRegistryService.matchRoute(method, path)
        : matchRouteInRoutes(
            runtimeRegistryService.requireRoutes(),
            method,
            path,
          );

    if (matchedRoute) {
      const routeMethodConfig = resolveRouteMethodConfig(matchedRoute.route, method);
      if (!routeMethodConfig) return next();
      const realClientIP = resolveClientIpFromRequest(req);
      const needsRawBody =
        routeMethodConfig.needsRawBody !== false ||
        (typeof runtimeRegistryService.anyEnabledSharedHelperMentionsRawBody ===
          'function' &&
          runtimeRegistryService.anyEnabledSharedHelperMentionsRawBody());
      if (!needsRawBody) {
        clearRawBody(req);
      }

      const routePath = matchedRoute.route.path || req.baseUrl;
      const { route, params } = matchedRoute;
      const handlerRecord = routeMethodConfig.handler ?? null;
      const handler = handlerRecord?.logic ?? null;

      const buildContext = () => {
        const context = dynamicContextFactory.createHttp(req, {
          params: params ?? {},
          realClientIP,
          includeRawBody: needsRawBody,
        });

        const createRateLimitHelper = () => {
          const check = async (
            key: string,
            options: { maxRequests: number; perSeconds: number },
          ) => rateLimitService.check(key, options);

          return {
            check,
            byIp: async (options: { maxRequests: number; perSeconds: number }) =>
              check(`ip:${realClientIP}:${routePath}`, options),
            byUser: async (options: { maxRequests: number; perSeconds: number }) =>
              check(`user:${req.user?.id ?? req.user?._id ?? 'anonymous'}:${routePath}`, options),
            byRoute: async (options: { maxRequests: number; perSeconds: number }) =>
              check(`route:${routePath}`, options),
            byIpGlobal: async (options: { maxRequests: number; perSeconds: number }) =>
              check(`ip:${realClientIP}`, options),
            byUserGlobal: async (options: { maxRequests: number; perSeconds: number }) =>
              check(`user:${req.user?.id ?? req.user?._id ?? 'anonymous'}`, options),
            reset: async (key: string) => rateLimitService.reset(key),
            status: async (
              key: string,
              options: { maxRequests: number; perSeconds: number },
            ) => rateLimitService.status(key, options),
          };
        };

        Object.defineProperty(context.$helpers, '$rateLimit', {
          enumerable: true,
          configurable: true,
          get() {
            const helper = createRateLimitHelper();
            Object.defineProperty(context.$helpers, '$rateLimit', {
              value: helper,
              enumerable: true,
              configurable: true,
              writable: true,
            });
            return helper;
          },
        });
        if (req.authSource !== undefined) {
          context.$authSource = req.authSource;
        }
        if (req._uploadFile !== undefined) {
          context.$uploadFile = req._uploadFile;
        }
        if (req._uploadedFileInfo !== undefined) {
          context.$uploadedFile = req._uploadedFileInfo;
        } else if (req.file) {
          context.$uploadedFile = {
            originalname: req.file.originalname,
            mimetype: req.file.mimetype,
            encoding: req.file.encoding || 'utf8',
            path: req.file.path,
            size: req.file.size,
            fieldname: req.file.fieldname,
          };
        }

        const mainTableName = route.mainTable?.name;
        context.$repos = repoRegistryService.createReposProxy(
          context,
          mainTableName,
        );

        context.$trigger = (flowIdOrName: string | number, payload?: any) =>
          flowService.trigger(flowIdOrName, payload, req.user);

        if (
          !Object.prototype.hasOwnProperty.call(context, '$storage') ||
          (!Object.getOwnPropertyDescriptor(context, '$storage')?.get &&
            !context.$storage)
        ) {
          try {
            context.$storage = uploadFileHelper.createStorageHelper(context);
          } catch (error) {
            console.warn('Failed to initialize storage helpers:', error);
          }
        }
        return context;
      };

      const routeData: Record<PropertyKey, any> = {
        ...route,
        routeMethodConfig,
        routePermissions: routeMethodConfig.routePermissions ?? [],
        handlerRecord,
        handler,
        canonicalCrudOp: routeMethodConfig.canonicalCrudOp ?? null,
        canonicalPostHookMode: routeMethodConfig.canonicalPostHookMode ?? null,
        params,
        preHooks: routeMethodConfig.preHooks ?? [],
        postHooks: routeMethodConfig.postHooks ?? [],
        isPublic: routeMethodConfig.isPublic === true,
        clientIp: realClientIP,
        res,
      };
      let materializing = false;
      Object.defineProperty(routeData, 'context', {
        configurable: true,
        enumerable: true,
        get() {
          if (materializing) return undefined;
          materializing = true;
          try {
            const value = buildContext();
            routeData[MATERIALIZED_CONTEXT] = true;
            Object.defineProperty(routeData, 'context', {
              value,
              writable: true,
              configurable: true,
              enumerable: true,
            });
            return value;
          } finally {
            materializing = false;
          }
        },
        set(value: unknown) {
          routeData[MATERIALIZED_CONTEXT] = value !== undefined;
          Object.defineProperty(routeData, 'context', {
            value,
            writable: true,
            configurable: true,
            enumerable: true,
          });
        },
      });
      req.routeData = routeData;
    }

    next();
  };
}
