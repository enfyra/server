import { Logger } from '../../../shared/logger';
import { Server, Socket, type Namespace } from 'socket.io';
import { randomUUID } from 'node:crypto';
import { appendFileSync } from 'node:fs';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { resolveClientIpFromRequest } from '../../../shared/utils/client-ip.util';
import {
  RuntimeRegistryService,
  type WebSocketGateway,
} from '../../../engines/cache';
import { BuiltInSocketRegistry } from '../services/built-in-socket.registry';
import { EnvService } from '../../../shared/services';
import { CACHE_IDENTIFIERS } from '../../../shared/utils/cache-events.constants';
import {
  ENFYRA_ADMIN_ROOT_WEBSOCKET_ROOM,
  ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
  ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM,
} from '../../../shared/utils/constant';
import { QueryBuilderService } from '@enfyra/kernel';
import { RedisAdminService } from '../../admin/services/redis-admin.service';
import {
  loadCachedUserWithRoles,
  withUserRequestContext,
} from '../../../shared/utils/load-user-with-role.util';
import type { Cradle } from '../../../container';
import type { TUserIdentity } from '../../../shared/types/authenticated-user.types';

interface SocketData extends Socket {
  data: {
    user?: any;
    userId?: TUserIdentity;
  };
}

type RoomFanoutJob = {
  path: string;
  room: string;
  event: string;
  data: any;
  done?: () => void;
};

export class DynamicWebSocketGateway {
  server!: Server;
  private readonly logger = new Logger(DynamicWebSocketGateway.name);
  private readonly roomFanoutCommand = 'enfyra:chunk-room-emit';
  private readonly roomFanoutChunkThreshold: number;
  private readonly roomFanoutChunkSize: number;
  private readonly roomFanoutParallelChunks: number;
  private readonly roomFanoutBackpressureThreshold: number;
  private readonly roomFanoutMaxQueueSize: number;
  private registeredGateways = new Set<string>();
  private namespaceBindings?: WeakSet<Namespace>;
  private gatewayConfigsByPath = new Map<string, any>();
  private roomFanoutQueues = new Map<string, RoomFanoutJob[]>();
  private activeRoomFanoutQueues = new Set<string>();
  private redisPubClient: Redis | null = null;
  private redisSubClient: Redis | null = null;
  private ownsRedisPubClient = true;
  private readonly sharedRedis?: Redis;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly builtInRegistry: BuiltInSocketRegistry;
  private readonly envService: EnvService;
  private readonly queryBuilderService: QueryBuilderService;
  private readonly redisAdminService: RedisAdminService;
  private readonly lazyRef: Cradle;

  constructor(deps: {
    runtimeRegistryService: RuntimeRegistryService;
    builtInSocketRegistry: BuiltInSocketRegistry;
    eventEmitter?: any;
    envService: EnvService;
    queryBuilderService: QueryBuilderService;
    redisAdminService: RedisAdminService;
    lazyRef: Cradle;
    redis?: Redis;
  }) {
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.builtInRegistry = deps.builtInSocketRegistry;
    this.envService = deps.envService;
    this.queryBuilderService = deps.queryBuilderService;
    this.redisAdminService = deps.redisAdminService;
    this.lazyRef = deps.lazyRef;
    if (deps.redis !== undefined) {
      this.sharedRedis = deps.redis;
    }
    this.roomFanoutChunkThreshold = this.readPositiveEnvNumber(
      'WS_ROOM_FANOUT_CHUNK_THRESHOLD',
      200,
    );
    this.roomFanoutChunkSize = this.readPositiveEnvNumber(
      'WS_ROOM_FANOUT_CHUNK_SIZE',
      100,
    );
    this.roomFanoutParallelChunks = this.readPositiveEnvNumber(
      'WS_ROOM_FANOUT_PARALLEL_CHUNKS',
      4,
    );
    this.roomFanoutBackpressureThreshold = this.readPositiveEnvNumber(
      'WS_ROOM_FANOUT_BACKPRESSURE_THRESHOLD',
      1000,
    );
    this.roomFanoutMaxQueueSize = Math.max(
      this.roomFanoutBackpressureThreshold * 5,
      this.readPositiveEnvNumber('WS_ROOM_FANOUT_MAX_QUEUE', 5000),
    );
  }

  private async setupRedisAdapter(server: Server) {
    const redisUri = this.envService.get('REDIS_URI');
    const redisHost = this.envService.get('REDIS_HOST') || 'localhost';
    const redisPort = 6379;
    const redisDb = 0;
    const redisPassword = this.envService.get('REDIS_PASSWORD');
    const nodeName = this.envService.get('NODE_NAME') || '';
    const keyPrefix = nodeName ? `${nodeName}:socket.io:` : 'socket.io:';

    const redisOptions = redisUri
      ? { lazyConnect: true }
      : {
          host: redisHost,
          port: redisPort,
          db: redisDb,
          password: redisPassword,
          lazyConnect: true,
        };
    const redisSubOptions = { ...redisOptions, enableReadyCheck: false };

    let pubClient: Redis;
    let subClient: Redis;
    const connectPromises: Promise<unknown>[] = [];

    if (this.sharedRedis && typeof this.sharedRedis.duplicate === 'function') {
      pubClient = this.sharedRedis;
      this.ownsRedisPubClient = false;
      subClient = this.sharedRedis.duplicate({ enableReadyCheck: false });
      if (pubClient.status === 'wait' && typeof pubClient.connect === 'function') {
        connectPromises.push(pubClient.connect());
      }
      if (subClient.status === 'wait' && typeof subClient.connect === 'function') {
        connectPromises.push(subClient.connect());
      }
    } else {
      pubClient = redisUri
        ? new Redis(redisUri, redisOptions)
        : new Redis(redisOptions);
      this.ownsRedisPubClient = true;
      subClient = redisUri
        ? new Redis(redisUri, redisSubOptions)
        : new Redis(redisSubOptions);
      connectPromises.push(pubClient.connect(), subClient.connect());
    }

    pubClient.setMaxListeners(50);
    subClient.setMaxListeners(50);

    this.redisPubClient = pubClient;
    this.redisSubClient = subClient;

    if (connectPromises.length > 0) {
      await Promise.all(connectPromises);
    }

    server.adapter(createAdapter(pubClient, subClient, { key: keyPrefix }));
    this.logger.log(`Redis adapter configured (prefix: ${keyPrefix})`);
  }

  private setupRoomFanoutCommandListener(server: Server) {
    server.removeAllListeners(this.roomFanoutCommand);
    server.on(
      this.roomFanoutCommand,
      (path: string, room: string, event: string, data: any) => {
        this.enqueueChunkedLocalRoomEmit(path, room, event, data);
      },
    );
  }

  async afterInit(server: Server) {
    this.server = server;
    await this.setupRedisAdapter(server);
    this.setupRoomFanoutCommandListener(server);
    await this.registerGateways();
    this.logger.log('WebSocket Gateway initialized');
  }

  private updateGatewayConfigs(gateways: any[]) {
    this.gatewayConfigsByPath.clear();
    for (const g of gateways) {
      this.gatewayConfigsByPath.set(g.path, g);
    }
  }

  async registerGateways() {
    if (!this.server) return;
    try {
      const gateways = this.runtimeRegistryService.requireActiveData<
        WebSocketGateway[]
      >(CACHE_IDENTIFIERS.WEBSOCKET);
      const previousGatewaysByPath = new Map(this.gatewayConfigsByPath);
      const newPaths = new Set(gateways.map((g: any) => g.path));
      for (const path of this.registeredGateways) {
        if (path === ENFYRA_ADMIN_WEBSOCKET_NAMESPACE) continue;
        if (!newPaths.has(path)) {
          const namespace = this.server.of(path);
          namespace.disconnectSockets();
          this.registeredGateways.delete(path);
        }
      }
      this.updateGatewayConfigs(gateways);
      for (const gateway of gateways) {
        if (this.registeredGateways.has(gateway.path)) {
          if (
            this.gatewayRuntimeContractChanged(
              previousGatewaysByPath.get(gateway.path),
              gateway,
            )
          ) {
            for (const socket of this.server.of(gateway.path).sockets.values()) {
              socket.conn.close();
            }
          }
          continue;
        }
        this.setupNamespace(gateway.path);
        this.registeredGateways.add(gateway.path);
      }
      this.logger.log(`Registered ${gateways.length} websocket gateways`);
    } catch (error) {
      this.logger.error('Failed to register websocket gateways:', error);
      throw error;
    }
  }

  private gatewayRuntimeContractChanged(
    previousGateway: WebSocketGateway | undefined,
    nextGateway: WebSocketGateway,
  ) {
    if (!previousGateway) return false;
    return (
      this.gatewayRuntimeContractSignature(previousGateway) !==
      this.gatewayRuntimeContractSignature(nextGateway)
    );
  }

  private gatewayRuntimeContractSignature(gateway: WebSocketGateway) {
    const events = [...(gateway.events ?? [])]
      .map((event) => ({
        id: event.id,
        eventName: event.eventName ?? null,
        sourceCode: event.sourceCode ?? null,
        compiledCode: event.compiledCode ?? null,
        scriptLanguage: event.scriptLanguage ?? null,
        timeout: event.timeout ?? null,
        isEnabled: event.isEnabled,
      }))
      .sort((left, right) => String(left.id).localeCompare(String(right.id)));
    return JSON.stringify({
      requireAuth: gateway.requireAuth ?? true,
      sourceCode: gateway.sourceCode ?? null,
      compiledCode: gateway.compiledCode ?? null,
      scriptLanguage: gateway.scriptLanguage ?? null,
      connectionHandlerTimeout: gateway.connectionHandlerTimeout ?? null,
      events,
    });
  }

  private setupNamespace(path: string) {
    const namespace = this.server.of(path);
    this.namespaceBindings ??= new WeakSet<Namespace>();
    if (this.namespaceBindings.has(namespace)) return;
    this.namespaceBindings.add(namespace);
    namespace.use(async (socket: SocketData, next) => {
      const gateway = this.gatewayConfigsByPath.get(path);
      if (!gateway) {
        return next(new Error('Gateway not configured'));
      }
      if (gateway.requireAuth) {
        const cookieHeader = socket.handshake.headers?.cookie;
        const cookieToken =
          cookieHeader
            ?.split(';')
            .map((c) => c.trim())
            .find((c) => c.startsWith('accessToken='))
            ?.slice('accessToken='.length) || null;
        try {
          let authenticated =
            await this.lazyRef.authenticationService.authenticate({
              headers: socket.handshake.headers,
            });
          const bootstrapToken = socket.handshake.auth?.token || cookieToken;
          if (!authenticated && bootstrapToken) {
            authenticated =
              await this.lazyRef.authenticationService.authenticate({
                headers: { authorization: `Bearer ${bootstrapToken}` },
              });
          }
          if (!authenticated) {
            const err = new Error('Authentication token required');
            (err as any).data = { code: 'AUTH_REQUIRED', path };
            this.logger.warn(
              `Connection rejected: no token provided for ${path}`,
            );
            return next(err);
          }
          socket.data.user = authenticated.user;
          socket.data.userId =
            authenticated.user.id ||
            authenticated.user._id ||
            authenticated.payload.id;
          next();
        } catch (error) {
          const err = new Error('Invalid authentication token');
          (err as any).data = { code: 'AUTH_INVALID', path };
          this.logger.warn(`Connection rejected: invalid token for ${path}`);
          return next(err);
        }
      } else {
        next();
      }
    });
    namespace.on('connection', async (socket: SocketData) => {
      const gatewayData = this.gatewayConfigsByPath.get(path);
      if (!gatewayData) {
        this.logger.warn(
          `Connection rejected: missing gateway data for ${path}`,
        );
        socket.emit('auth_error', {
          code: 'AUTH_REJECTED',
          message: 'Authentication failed',
        });
        socket.disconnect(true);
        return;
      }
      if (gatewayData.requireAuth && !socket.data.userId) {
        this.logger.warn(
          `Connection rejected: auth required but no user for ${gatewayData.path}`,
        );
        socket.emit('auth_error', {
          code: 'AUTH_REQUIRED',
          message: 'Authentication token required',
        });
        socket.disconnect(true);
        return;
      }
      let releaseConnectionReady!: () => void;
      let connectionReadyError: any = null;
      const connectionReady = new Promise<void>((resolve) => {
        releaseConnectionReady = resolve;
      });
      const roomName = socket.data.userId
        ? `user_${socket.data.userId}`
        : `user_${socket.id}`;
      socket.join(roomName);
      this.writeEventTrace({
        type: 'ws_register_socket_events',
        path: gatewayData.path,
        events: (gatewayData.events ?? []).map((event: any) => event.eventName),
      });
      for (const event of gatewayData.events) {
        const eventName = event.eventName;
        socket.on(eventName, async (payload: any, ack: any) => {
          const requestId = randomUUID();
          const socketReceivedAt = Date.now();
          let ackSentAt: number | null = null;
          try {
            await connectionReady;
            if (connectionReadyError) throw connectionReadyError;
            const builtInScript = this.builtInRegistry.getEventScript(
              path,
              eventName,
            );
            const freshEvent: any = event;
            const script = builtInScript ?? event.handlerScript;
            const sourceCode = builtInScript ?? event.sourceCode ?? script;
            const scriptLanguage = event.scriptLanguage ?? 'typescript';
            const scriptRecord = builtInScript ? null : event;

            if (script) {
              if (typeof ack === 'function') {
                ack({ accepted: true, queued: true, requestId, eventName });
                ackSentAt = Date.now();
              }
              await this.runEventScript({
                requestId,
                socket,
                eventName,
                payload,
                gatewayPath: gatewayData.path,
                script,
                sourceCode,
                scriptLanguage,
                scriptRecord,
                timeout: freshEvent?.timeout ?? event.timeout,
                socketReceivedAt,
                ackSentAt,
              });
              return;
            }

            this.logger.warn(
              `No handler for event ${eventName} on ${gatewayData.path}`,
            );
            if (typeof ack === 'function') {
              ack({
                accepted: false,
                queued: false,
                requestId,
                eventName,
                error: {
                  code: 'NO_HANDLER',
                  message: 'No handler configured',
                },
              });
            }
            return;
          } catch (error) {
            this.logger.error(`Event handler failed for ${eventName}:`, error);
            if (typeof ack === 'function' && ackSentAt === null) {
              ack({
                accepted: false,
                queued: false,
                requestId,
                eventName,
                error: {
                  code: 'WS_HANDLER_ERROR',
                  message: getErrorMessage(error) || 'Websocket handler failed',
                },
              });
            }
            if (!(error as any)?.__wsErrorEmitted) {
              socket.emit('ws:error', {
                requestId,
                eventName,
                code: 'WS_HANDLER_ERROR',
                message: getErrorMessage(error) || 'Websocket handler failed',
              });
            }
          }
        });
      }
      const failConnectionReady = (error: any) => {
        connectionReadyError = error;
        releaseConnectionReady();
      };
      try {
        if (gatewayData.requireAuth) {
          const user = await this.loadSocketUser(socket);
          if (!user) {
            this.logger.warn(
              `Connection rejected: authenticated user not found for ${gatewayData.path}`,
            );
            socket.emit('auth_error', {
              code: 'AUTH_USER_NOT_FOUND',
              message: 'Authenticated user not found',
            });
            failConnectionReady(new Error('Authenticated user not found'));
            socket.disconnect(true);
            return;
          }
        }
        if (path === ENFYRA_ADMIN_WEBSOCKET_NAMESPACE) {
          try {
            await this.setupAdminSocket(socket);
          } catch (error) {
            this.logger.warn(
              `Admin socket setup failed: ${getErrorMessage(error)}`,
            );
          }
        }
        const builtInConnectionScript =
          this.builtInRegistry.getConnectionScript(path);
        const connectionScript =
          builtInConnectionScript ?? gatewayData.connectionHandlerScript;
        if (connectionScript) {
          const connectionSourceCode =
            builtInConnectionScript ??
            gatewayData.sourceCode ??
            connectionScript;
          const connectionScriptRecord = builtInConnectionScript
            ? null
            : gatewayData;
          try {
            await this.runConnectionScript(
              socket,
              gatewayData,
              connectionScript,
              connectionSourceCode,
              connectionScriptRecord,
            );
          } catch (error) {
            this.logger.error(
              `Connection handler failed for ${socket.id}:`,
              error,
            );
            failConnectionReady(error);
            socket.disconnect();
            return;
          }
        }
        releaseConnectionReady();
      } catch (error) {
        failConnectionReady(error);
        socket.disconnect();
      }
    });
  }

  private async runConnectionScript(
    socket: SocketData,
    gatewayData: any,
    script: string,
    sourceCode: string,
    scriptRecord: any,
  ) {
    const user = this.getSocketUser(socket);
    const ctx = this.lazyRef.dynamicContextFactory.createWebsocketConnection({
      gatewayPath: gatewayData.path,
      socketId: socket.id,
      clientInfo: {
        id: socket.id,
        ip: resolveClientIpFromRequest(socket.request),
        headers: socket.handshake.headers,
        auth: socket.handshake.auth,
      },
      user,
    });
    ctx.$repos = this.lazyRef.repoRegistryService.createReposProxy(ctx);
    ctx.$trigger = (flowIdOrName: string | number, payload?: any) =>
      this.lazyRef.flowService.trigger(flowIdOrName, payload, user);

    await this.lazyRef.executorEngineService.run(
      script,
      ctx,
      gatewayData.connectionHandlerTimeout,
      {
        sourceCode,
        scriptLanguage: gatewayData.scriptLanguage ?? 'typescript',
        ...(scriptRecord
          ? {
              onCompiledCodeRepair: () =>
                this.lazyRef.runtimeScriptRepairService?.repairScriptRecord(
                  'enfyra_websocket',
                  scriptRecord,
                ),
            }
          : {}),
      },
    );
  }

  private async runEventScript(options: {
    requestId: string;
    socket: SocketData;
    eventName: string;
    payload: any;
    gatewayPath: string;
    script: string;
    sourceCode?: string | null;
    scriptLanguage?: string | null;
    scriptRecord?: any;
    timeout: number;
    socketReceivedAt: number;
    ackSentAt: number | null;
  }) {
    const startedAt = Date.now();
    const {
      requestId,
      socket,
      eventName,
      payload,
      gatewayPath,
      script,
      sourceCode,
      scriptLanguage,
      scriptRecord,
      timeout,
      socketReceivedAt,
      ackSentAt,
    } = options;
    const user = this.getSocketUser(socket);
    const ctx = this.lazyRef.dynamicContextFactory.createWebsocketEvent({
      gatewayPath,
      socketId: socket.id,
      eventName,
      payload,
      user,
    });
    ctx.$repos = this.lazyRef.repoRegistryService.createReposProxy(ctx);
    ctx.$trigger = (flowIdOrName: string | number, payload?: any) =>
      this.lazyRef.flowService.trigger(flowIdOrName, payload, user);

    try {
      const result = await this.lazyRef.executorEngineService.run(
        script,
        ctx,
        timeout,
        {
          sourceCode: sourceCode ?? script,
          scriptLanguage: scriptLanguage ?? 'typescript',
          ...(scriptRecord
            ? {
                onCompiledCodeRepair: () =>
                  this.lazyRef.runtimeScriptRepairService?.repairScriptRecord(
                    'enfyra_websocket_event',
                    scriptRecord,
                  ),
              }
            : {}),
        },
      );
      ctx.$socket?.reply?.('ws:result', {
        requestId,
        eventName,
        success: true,
        result,
        logs: ctx.$share?.$logs || [],
      });
      const endedAt = Date.now();
      this.writeEventTrace({
        type: 'ws_event',
        mode: 'inline',
        status: 'success',
        requestId,
        eventName,
        gatewayPath,
        socketReceivedAt,
        ackSentAt,
        workerStartedAt: startedAt,
        executorEndedAt: endedAt,
        queueWaitMs: 0,
        executorMs: endedAt - startedAt,
        inlineExecutorMs: endedAt - startedAt,
        totalHandlerMs: endedAt - socketReceivedAt,
        messageId: payload?.id,
        kind: payload?.kind,
      });
    } catch (error: any) {
      const failedAt = Date.now();
      ctx.$socket?.reply?.('ws:error', {
        requestId,
        eventName,
        success: false,
        code: error?.errorCode || error?.code || 'WS_HANDLER_ERROR',
        message: error?.message || 'Websocket handler failed',
        logs: ctx.$share?.$logs || [],
        details: error?.details,
      });
      if (error && typeof error === 'object') {
        error.__wsErrorEmitted = true;
      }
      this.writeEventTrace({
        type: 'ws_event',
        mode: 'inline',
        status: 'error',
        requestId,
        eventName,
        gatewayPath,
        socketReceivedAt,
        ackSentAt,
        workerStartedAt: startedAt,
        failedAt,
        queueWaitMs: 0,
        totalHandlerMs: failedAt - socketReceivedAt,
        messageId: payload?.id,
        kind: payload?.kind,
        error: error?.message || String(error),
      });
      throw error;
    }
  }

  private getSocketUser(socket: SocketData) {
    if (socket.data.user) return socket.data.user;
    const userId = socket.data.userId;
    return userId === undefined || userId === null ? null : { id: userId };
  }

  private writeEventTrace(entry: Record<string, any>) {
    const file = process.env.WS_EVENT_TRACE_FILE;
    if (!file) return;
    try {
      appendFileSync(file, `${JSON.stringify(entry)}\n`);
    } catch {}
  }

  private async setupAdminSocket(socket: SocketData) {
    const user = await this.loadSocketUser(socket);
    if (user?.isRootAdmin) {
      socket.join(ENFYRA_ADMIN_ROOT_WEBSOCKET_ROOM);
    }
    let subscriptionRevision = 0;
    socket.on(
      '$system:runtime:subscribe',
      async (_payload: unknown, ack: unknown) => {
        const revision = ++subscriptionRevision;
        try {
          const currentUser = await this.loadSocketUser(socket);
          if (!currentUser?.isRootAdmin)
            throw new Error('Root admin access required');
          if (revision !== subscriptionRevision) return;
          await socket.join(ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM);
          if (revision !== subscriptionRevision) {
            await socket.leave(ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM);
            return;
          }
          this.lazyRef?.runtimeMonitorService?.markViewerActive?.();
          if (typeof ack === 'function') ack({ success: true });
        } catch (error) {
          if (typeof ack === 'function') {
            ack({
              success: false,
              error: {
                message:
                  getErrorMessage(error) || 'Runtime subscription failed',
              },
            });
          }
        }
      },
    );
    socket.on(
      '$system:runtime:unsubscribe',
      async (_payload: unknown, ack: unknown) => {
        subscriptionRevision++;
        await socket.leave(ENFYRA_RUNTIME_MONITOR_WEBSOCKET_ROOM);
        if (typeof ack === 'function') ack({ success: true });
      },
    );
    socket.on('disconnect', () => {
      subscriptionRevision++;
    });

    socket.on(
      '$system:runtime:metrics:get',
      async (_payload: unknown, ack: unknown) => {
        try {
          const user = await this.loadSocketUser(socket);
          if (!user?.isRootAdmin) throw new Error('Root admin access required');
          if (typeof ack !== 'function') return;
          const data =
            await this.lazyRef.runtimeMonitorService.getClusterSnapshot();
          ack({ success: true, data });
        } catch (error) {
          if (typeof ack === 'function') {
            ack({
              success: false,
              error: {
                message:
                  getErrorMessage(error) || 'Runtime metrics request failed',
              },
            });
          }
        }
      },
    );

    socket.on('$system:redis:overview:get', async (_payload: any, ack: any) => {
      await this.ackRedisAdmin(socket, ack, () =>
        this.redisAdminService.getOverview(),
      );
    });
    socket.on('$system:redis:keys:list', async (payload: any, ack: any) => {
      await this.ackRedisAdmin(socket, ack, () =>
        this.redisAdminService.listKeys({
          sessionId: payload?.sessionId,
          page: payload?.page,
          cursor: payload?.cursor,
          pattern: payload?.pattern,
          count: payload?.count,
          filter: payload?.filter,
        }),
      );
    });
    socket.on('$system:redis:key:get', async (payload: any, ack: any) => {
      await this.ackRedisAdmin(socket, ack, () =>
        this.redisAdminService.getKey(String(payload?.key || ''), {
          limit: payload?.limit,
        }),
      );
    });
  }

  private async ackRedisAdmin<T>(
    socket: SocketData,
    ack: any,
    callback: () => Promise<T>,
  ) {
    try {
      const user = await this.loadSocketUser(socket);
      if (!user?.isRootAdmin) {
        throw new Error('Root admin access required');
      }
      const data = await callback();
      if (typeof ack === 'function') ack({ success: true, data });
    } catch (error) {
      const message = getErrorMessage(error) || 'Redis admin request failed';
      if (typeof ack === 'function') {
        ack({ success: false, error: { message } });
      } else {
        socket.emit('$system:redis:error', { message });
      }
    }
  }

  private async loadSocketUser(socket: SocketData): Promise<any | null> {
    const currentUser = socket.data.user as any;
    if (currentUser?.isRootAdmin !== undefined) return currentUser;
    const id = currentUser?.id ?? currentUser?.userId;
    if (id === undefined || id === null) return null;
    const cachedUser = await loadCachedUserWithRoles(
      this.queryBuilderService,
      undefined,
      id,
    );
    if (cachedUser) {
      const user = withUserRequestContext(cachedUser, {
        loginProvider: currentUser?.loginProvider,
      });
      socket.data.user = user;
      socket.data.userId = user.id || user._id || id;
      return user;
    }
    return null;
  }

  async handleConnection(_client: Socket) {}
  async handleDisconnect(_client: Socket) {}

  async onDestroy() {
    try {
      this.server?.close();
    } catch {}
    if (this.ownsRedisPubClient) {
      try {
        this.redisPubClient?.disconnect();
      } catch {}
    }
    try {
      this.redisSubClient?.disconnect();
    } catch {}
  }

  async reloadGateways() {
    this.logger.log('Reloading websocket gateways...');
    await this.registerGateways();
    this.logger.log(
      `Gateways reloaded. Total registered: ${this.registeredGateways.size}`,
    );
  }

  async refreshGateways() {
    if (this.server) {
      await this.reloadGateways();
      return;
    }
    await this.registerGateways();
  }

  joinRoom(path: string, socketId: string, room: string) {
    const socket = this.server.of(path).sockets.get(socketId);
    if (socket) socket.join(room);
  }

  leaveRoom(path: string, socketId: string, room: string) {
    const socket = this.server.of(path).sockets.get(socketId);
    if (socket) socket.leave(room);
  }

  disconnectSocket(path: string, socketId: string) {
    const socket = this.server.of(path).sockets.get(socketId);
    if (socket) socket.disconnect(true);
  }

  emitToUser(userId: number | string, event: string, data: any) {
    const room = `user_${userId}`;
    for (const path of this.registeredGateways) {
      this.server.of(path).to(room).emit(event, data);
    }
  }

  emitToRoom(path: string, room: string, event: string, data: any) {
    void this.emitToNamespaceRoom(path, room, event, data);
  }

  broadcastToRoom(
    path: string,
    socketId: string,
    room: string,
    event: string,
    data: any,
  ) {
    this.server.of(path).sockets.get(socketId)?.to(room).emit(event, data);
  }

  emitToNamespace(path: string, event: string, data: any) {
    this.server.of(path).emit(event, data);
  }

  async emitToNamespaceRoom(
    path: string,
    room: string,
    event: string,
    data: any,
  ) {
    const localSize = this.localNamespaceRoomSize(path, room);
    if (localSize < this.roomFanoutChunkThreshold) {
      this.server.of(path).to(room).emit(event, data);
      return;
    }
    const backpressure = this.enqueueChunkedLocalRoomEmit(
      path,
      room,
      event,
      data,
    );
    this.emitRoomFanoutCommand(path, room, event, data);
    await backpressure;
  }

  private emitRoomFanoutCommand(
    path: string,
    room: string,
    event: string,
    data: any,
  ) {
    try {
      this.server.serverSideEmit(
        this.roomFanoutCommand,
        path,
        room,
        event,
        data,
      );
    } catch (error) {
      this.logger.error(
        `Failed to publish chunked room fanout for ${path}:${room}:`,
        error,
      );
    }
  }

  private enqueueChunkedLocalRoomEmit(
    path: string,
    room: string,
    event: string,
    data: any,
  ): Promise<void> {
    const key = `${path}:${room}`;
    const queue = this.roomFanoutQueues.get(key);
    const queueDepth = queue?.length || 0;
    if (queueDepth >= this.roomFanoutMaxQueueSize) {
      this.logger.warn(
        `Dropping chunked room fanout for ${key}; queue depth ${queueDepth} reached limit ${this.roomFanoutMaxQueueSize}`,
      );
      return Promise.resolve();
    }
    let done: (() => void) | undefined;
    const shouldBackpressure =
      queueDepth >= this.roomFanoutBackpressureThreshold;
    const backpressure = shouldBackpressure
      ? new Promise<void>((resolve) => {
          done = resolve;
        })
      : Promise.resolve();
    const job = { path, room, event, data, ...(done ? { done } : {}) };
    if (queue) {
      queue.push(job);
    } else {
      this.roomFanoutQueues.set(key, [job]);
    }
    if (this.activeRoomFanoutQueues.has(key)) return backpressure;
    this.activeRoomFanoutQueues.add(key);
    void this.drainRoomFanoutQueue(key);
    return backpressure;
  }

  private async drainRoomFanoutQueue(key: string) {
    try {
      while (true) {
        const queue = this.roomFanoutQueues.get(key);
        const job = queue?.shift();
        if (!job) {
          this.roomFanoutQueues.delete(key);
          return;
        }
        if (!queue?.length) this.roomFanoutQueues.delete(key);
        try {
          await this.emitLocalRoomInChunks(job);
        } finally {
          job.done?.();
        }
      }
    } catch (error) {
      this.logger.error(`Chunked room fanout failed for ${key}:`, error);
    } finally {
      this.activeRoomFanoutQueues.delete(key);
      const queue = this.roomFanoutQueues.get(key);
      if (queue?.length) {
        this.activeRoomFanoutQueues.add(key);
        void this.drainRoomFanoutQueue(key);
      }
    }
  }

  private async emitLocalRoomInChunks(job: RoomFanoutJob) {
    const namespace = this.server.of(job.path);
    const socketIds = [...(namespace.adapter.rooms.get(job.room) ?? [])];
    if (socketIds.length === 0) {
      await this.yieldToEventLoop();
      return;
    }
    const encoded = this.preEncodeRoomEvent(namespace, job.event, job.data);
    const windowSize = Math.max(
      this.roomFanoutChunkSize,
      this.roomFanoutChunkSize * this.roomFanoutParallelChunks,
    );
    for (let i = 0; i < socketIds.length; i += windowSize) {
      const window = socketIds.slice(i, i + windowSize);
      for (let j = 0; j < window.length; j += this.roomFanoutChunkSize) {
        const chunk = window.slice(j, j + this.roomFanoutChunkSize);
        queueMicrotask(() => {
          try {
            for (const socketId of chunk) {
              const socket = namespace.sockets.get(socketId);
              if (
                !socket ||
                socket.connected === false ||
                !namespace.adapter.rooms.get(job.room)?.has(socketId)
              ) {
                continue;
              }
              if (encoded) {
                const rawSocket = socket as unknown as {
                  notifyOutgoingListeners?: (packet: {
                    type: number;
                    nsp: string;
                    data: unknown[];
                  }) => void;
                  client?: {
                    conn?: { readyState?: string };
                    writeToEngine?: (
                      encodedPackets: string[],
                      opts: { preEncoded: true },
                    ) => void;
                  };
                };
                if (typeof rawSocket.client?.writeToEngine === 'function') {
                  const readyState = rawSocket.client.conn?.readyState;
                  if (readyState && readyState !== 'open') continue;
                  rawSocket.notifyOutgoingListeners?.(encoded.packet);
                  rawSocket.client.writeToEngine(
                    encoded.encodedPackets,
                    encoded.packetOpts,
                  );
                  continue;
                }
              }
              socket.emit(job.event, job.data);
            }
          } catch (error) {
            this.logger.error(
              `Failed microtask room emit for ${job.path}:${job.room}:`,
              error,
            );
          }
        });
      }
      if (i + windowSize < socketIds.length) {
        await this.yieldToEventLoop();
      }
    }
    await this.yieldToEventLoop();
  }

  private hasBinaryValue(
    value: unknown,
    seen = new WeakSet<object>(),
  ): boolean {
    if (value === null || typeof value !== 'object') return false;
    if (
      Buffer.isBuffer(value) ||
      ArrayBuffer.isView(value) ||
      value instanceof ArrayBuffer
    ) {
      return true;
    }
    if (seen.has(value)) return false;
    seen.add(value);
    if (Array.isArray(value)) {
      for (const item of value) {
        if (this.hasBinaryValue(item, seen)) return true;
      }
      return false;
    }
    for (const entry of Object.values(value as Record<string, unknown>)) {
      if (this.hasBinaryValue(entry, seen)) return true;
    }
    return false;
  }

  private preEncodeRoomEvent(
    namespace: ReturnType<Server['of']>,
    event: string,
    data: unknown,
  ): {
    packet: { type: number; nsp: string; data: unknown[] };
    encodedPackets: string[];
    packetOpts: { preEncoded: true };
  } | null {
    if (typeof data === 'function' || this.hasBinaryValue(data)) return null;
    const nsInternal = namespace as unknown as {
      name?: string;
      server?: {
        opts?: { connectionStateRecovery?: unknown };
        encoder?: { encode?: (packet: unknown) => unknown[] };
      };
      adapter?: {
        encoder?: { encode?: (packet: unknown) => unknown[] };
      };
    };
    if (nsInternal.server?.opts?.connectionStateRecovery) return null;
    const encoder =
      typeof nsInternal.server?.encoder?.encode === 'function'
        ? nsInternal.server.encoder
        : typeof nsInternal.adapter?.encoder?.encode === 'function'
          ? nsInternal.adapter.encoder
          : null;
    if (!encoder?.encode) return null;
    const packet = {
      type: 2,
      nsp: nsInternal.name ?? '/',
      data: [event, data],
    };
    let encoded: unknown[];
    try {
      encoded = encoder.encode(packet);
    } catch {
      return null;
    }
    if (
      !Array.isArray(encoded) ||
      encoded.length === 0 ||
      !encoded.every((item): item is string => typeof item === 'string')
    ) {
      return null;
    }
    return {
      packet,
      encodedPackets: encoded,
      packetOpts: { preEncoded: true },
    };
  }

  localNamespaceRoomSize(path: string, room: string) {
    return this.server.of(path).adapter.rooms.get(room)?.size || 0;
  }

  emitToLocalNamespaceRoom(
    path: string,
    room: string,
    event: string,
    data: unknown,
  ) {
    this.server.of(path).local.to(room).emit(event, data);
  }

  private yieldToEventLoop() {
    return new Promise<void>((resolve) => setImmediate(resolve));
  }

  private readPositiveEnvNumber(name: string, fallback: number) {
    const value = Number(process.env[name]);
    return Number.isFinite(value) && value > 0 ? value : fallback;
  }

  emitToSocket(path: string, socketId: string, event: string, data: any) {
    this.server.of(path).to(socketId).emit(event, data);
  }

  emitToAll(event: string, data: any) {
    for (const path of this.registeredGateways) {
      this.server.of(path).emit(event, data);
    }
  }

  getConnectionStats() {
    if (!this.server) {
      return { total: 0, namespaces: [] };
    }

    const paths = new Set([
      ENFYRA_ADMIN_WEBSOCKET_NAMESPACE,
      ...this.registeredGateways,
    ]);
    const namespaces = Array.from(paths).map((path) => {
      const namespace = this.server.of(path);
      const userIds = new Set<string>();
      for (const socket of namespace.sockets.values()) {
        const userId = (socket as SocketData).data?.userId;
        if (userId !== undefined && userId !== null) {
          userIds.add(String(userId));
        }
      }
      return {
        path,
        connected: namespace.sockets.size,
        users: userIds.size,
      };
    });

    return {
      total: namespaces.reduce((sum, item) => sum + item.connected, 0),
      namespaces,
    };
  }

  async roomSize(room: string): Promise<number> {
    let total = 0;
    for (const path of this.registeredGateways) {
      total += await this.countNamespaceRoom(path, room);
    }
    return total;
  }

  async namespaceRoomSize(path: string, room: string): Promise<number> {
    return await this.countNamespaceRoom(path, room);
  }

  private async countNamespaceRoom(
    path: string,
    room: string,
  ): Promise<number> {
    const operator = this.server.of(path).in(room);
    if (typeof operator.allSockets === 'function') {
      const sockets = await operator.allSockets();
      return sockets.size;
    }
    const sockets = await operator.fetchSockets();
    return sockets.length;
  }
}
