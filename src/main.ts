import * as http from 'http';
import * as net from 'net';
import { Server } from 'socket.io';
import { buildContainer } from './container';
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

function registerProcessErrorHandlers(logger: Logger): void {
  installConsoleErrorCapture();
  process.on('unhandledRejection', (reason) => {
    logger.fatal('Unhandled promise rejection', reason);
    void flushRuntimeLogsBeforeExit().finally(() => process.exit(1));
  });

  process.on('uncaughtException', (error) => {
    logger.fatal('Uncaught exception', error);
    void flushRuntimeLogsBeforeExit().finally(() => process.exit(1));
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

  const { container, server } = await runWithStartupOutput(async () => {
    if (!env.ENFYRA_REUSE_PORT) {
      await assertPortAvailable(env.PORT, logger);
    }
    const container = buildContainer();
    let server!: http.Server;
    await init(container, [
      {
        label: 'building HTTP server',
        run: () => {
          server = http.createServer(
            buildExpressApp(container, () => startupComplete),
          );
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
        run: () => container.cradle.flowExecutionQueueService.init(),
      },
    ]);
    startupComplete = true;
    if (process.send) process.send('ready');
    return { container, server };
  });

  logger.log(`Cold Start completed! Total: ${Date.now() - startTime}ms`);

  if (!process.env.DEV_WATCH) {
    let shuttingDown = false;
    for (const sig of ['SIGINT', 'SIGTERM'] as const) {
      process.on(sig, async () => {
        if (shuttingDown) return;
        shuttingDown = true;
        startupComplete = false;
        logger.log(`Received ${sig}, shutting down gracefully...`);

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
          shutdown(container)
            .then(() => {
              logger.log('Shutdown complete');
              process.exit(0);
            })
            .catch((error) => {
              logger.error('Shutdown error:', error);
              process.exit(1);
            });
        };

        forceCloseTimer = setTimeout(() => {
          server.closeAllConnections?.();
          handleShutdown(true);
        }, 8000);
        forceCloseTimer.unref();

        server.close(() => {
          logger.log('HTTP server closed');
          handleShutdown(false);
        });
        server.closeIdleConnections?.();
      });
    }
  }
}

main().catch((err) => {
  const logger = new Logger('Server');
  logger.fatal('Fatal boot error', err);
  void flushRuntimeLogsBeforeExit().finally(() => process.exit(1));
});
