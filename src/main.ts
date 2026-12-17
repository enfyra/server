import * as http from 'http';
import * as net from 'net';
import type { AwilixContainer } from 'awilix';
import { Server } from 'socket.io';
import { buildContainer, type Cradle } from './container';
import { init, shutdown } from './init';
import { buildExpressApp } from './express-app';
import { decideCorsOrigin } from './http/middlewares/cors-origin.middleware';
import { env } from './env';
import { Logger } from './shared/logger';
import {
  flushRuntimeLogsBeforeExit,
  installConsoleErrorCapture,
} from './shared/runtime-log-buffer';
import { runWithStartupOutput } from './shared/startup-log';

const HTTP_DRAIN_TIMEOUT_MS = 5000;
const SHUTDOWN_TIMEOUT_MS = 8000;
const FATAL_LOG_FLUSH_TIMEOUT_MS = 3000;

function flushLogsAndExitFatal(): void {
  const timer = setTimeout(() => process.exit(1), FATAL_LOG_FLUSH_TIMEOUT_MS);
  timer.unref?.();
  void flushRuntimeLogsBeforeExit().finally(() => {
    clearTimeout(timer);
    process.exit(1);
  });
}

function registerProcessErrorHandlers(logger: Logger): void {
  installConsoleErrorCapture();
  process.on('unhandledRejection', (reason) => {
    logger.fatal('Unhandled promise rejection', reason);
    flushLogsAndExitFatal();
  });

  process.on('uncaughtException', (error) => {
    logger.fatal('Uncaught exception', error);
    flushLogsAndExitFatal();
  });
}

async function assertPortAvailable(
  port: number,
  logger: Logger,
): Promise<void> {
  const probe = net.createServer();

  try {
    await new Promise<void>((resolve, reject) => {
      const onError = (err: NodeJS.ErrnoException) => {
        probe.removeListener('listening', onListening);
        reject(err);
      };
      const onListening = () => {
        probe.removeListener('error', onError);
        resolve();
      };
      probe.once('error', onError);
      probe.once('listening', onListening);
      probe.listen(port, '0.0.0.0');
    });
  } catch (err: any) {
    if (err?.code === 'EADDRINUSE') {
      logger.error(
        `Port ${port} is already in use. Another server instance may be running.`,
      );
    }
    throw err;
  } finally {
    if (probe.listening) {
      await new Promise<void>((resolve, reject) => {
        probe.close((err) => (err ? reject(err) : resolve()));
      });
    }
  }
}

async function main() {
  const startTime = Date.now();
  const logger = new Logger('Server');
  registerProcessErrorHandlers(logger);
  let startupComplete = false;
  let shuttingDown = false;
  let activeContainer: AwilixContainer<Cradle> | undefined;
  let activeServer: http.Server | undefined;

  const runBoundedShutdown = (container: AwilixContainer<Cradle>): void => {
    const shutdownTimer = setTimeout(() => {
      logger.error(`Shutdown timed out after ${SHUTDOWN_TIMEOUT_MS}ms; forcing exit`);
      process.exit(1);
    }, SHUTDOWN_TIMEOUT_MS);
    shutdownTimer.unref?.();

    shutdown(container)
      .then(() => {
        clearTimeout(shutdownTimer);
        logger.log('Shutdown complete');
        process.exit(0);
      })
      .catch((error) => {
        clearTimeout(shutdownTimer);
        logger.error('Shutdown error:', error);
        process.exit(1);
      });
  };

  if (!process.env.DEV_WATCH) {
    for (const sig of ['SIGINT', 'SIGTERM'] as const) {
      process.on(sig, () => {
        if (shuttingDown) return;
        shuttingDown = true;
        startupComplete = false;
        logger.log(`Received ${sig}, shutting down gracefully...`);

        if (!activeServer || !activeServer.listening) {
          if (activeContainer) {
            runBoundedShutdown(activeContainer);
          } else {
            process.exit(0);
          }
          return;
        }

        const srv = activeServer;
        const ctr = activeContainer!;
        let shutdownHandled = false;
        let forceCloseTimer: ReturnType<typeof setTimeout> | undefined;
        const handleShutdown = (closedByForce = false) => {
          if (shutdownHandled) return;
          shutdownHandled = true;
          if (forceCloseTimer) {
            clearTimeout(forceCloseTimer);
            forceCloseTimer = undefined;
          }
          if (closedByForce) {
            logger.warn('Closing active HTTP connections for shutdown');
          }
          runBoundedShutdown(ctr);
        };

        forceCloseTimer = setTimeout(() => {
          srv.closeAllConnections?.();
          handleShutdown(true);
        }, HTTP_DRAIN_TIMEOUT_MS);
        forceCloseTimer.unref?.();

        srv.close(() => {
          logger.log('HTTP server closed');
          handleShutdown(false);
        });
        srv.closeIdleConnections?.();
      });
    }
  }

  await runWithStartupOutput(async () => {
    if (!env.ENFYRA_REUSE_PORT) {
      await assertPortAvailable(env.PORT, logger);
    }
    const container = buildContainer();
    activeContainer = container;
    if (shuttingDown) {
      return { container, server: activeServer };
    }

    let server!: http.Server;
    await init(container, [
      {
        label: 'building HTTP server',
        run: () => {
          server = http.createServer(
            buildExpressApp(container, () => startupComplete),
          );
          activeServer = server;
          server.on('error', (err: NodeJS.ErrnoException) => {
            if (err.code === 'EADDRINUSE') return;
            logger.error('HTTP server runtime error', err);
            process.exit(1);
          });
        },
      },
      {
        label: 'initializing WebSocket gateways',
        run: async () => {
          const gateway = container.cradle.dynamicWebSocketGateway;
          if (gateway) {
            const io = new Server(server, {
              cors: {
                origin: (origin, callback) => {
                  const decision = decideCorsOrigin(
                    origin,
                    container.cradle.runtimeRegistryService.getCorsOriginPolicy(),
                  );
                  callback(null, decision.corsOrigin === '*' ? false : decision.corsOrigin ?? false);
                },
                credentials: true,
              },
              allowRequest: (req, callback) => {
                const origin = req.headers.origin;
                const decision = decideCorsOrigin(
                  typeof origin === 'string' ? origin : undefined,
                  container.cradle.runtimeRegistryService.getCorsOriginPolicy(),
                );
                callback(
                  decision.allowed ? null : 'Request origin is not allowed',
                  decision.allowed,
                );
              },
            });
            gateway.server = io;
            await gateway.afterInit(io);
            container.cradle.runtimeMonitorService?.start?.();
          }
        },
      },
      {
        label: 'listening for HTTP',
        run: async () => {
          if (shuttingDown) return;
          await new Promise<void>((resolve, reject) => {
            const onError = (err: NodeJS.ErrnoException) => {
              server.removeListener('listening', onListening);
              reject(err);
            };
            const onListening = () => {
              server.removeListener('error', onError);
              resolve();
            };
            server.once('error', onError);
            server.once('listening', onListening);
            if (env.ENFYRA_REUSE_PORT) {
              server.listen({
                port: env.PORT,
                host: '0.0.0.0',
                reusePort: true,
              });
            } else {
              server.listen(env.PORT, '0.0.0.0');
            }
          });
          logger.log(`HTTP listening on port ${env.PORT}`);
        },
      },
      {
        label: 'starting flow queue',
        run: () => {
          if (env.ENFYRA_PREFLIGHT) {
            logger.log('Preflight mode: skipping flow queue worker');
            return;
          }
          return container.cradle.flowExecutionQueueService.init();
        },
      },
    ]);
    if (shuttingDown) {
      return { container, server };
    }
    startupComplete = true;
    if (process.send) process.send('ready');
    return { container, server };
  });

  if (shuttingDown) return;
  logger.log(`Cold Start completed! Total: ${Date.now() - startTime}ms`);
}

main().catch((err) => {
  const logger = new Logger('Server');
  logger.fatal('Fatal boot error', err);
  flushLogsAndExitFatal();
});
