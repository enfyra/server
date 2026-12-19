import Redis from 'ioredis';
import { EnvService } from '../../../shared/services';
import type { IRedisPubSub } from '../../../domain/shared/interfaces/redis-pubsub.interface';

export class RedisPubSubService implements IRedisPubSub {
  public pub!: Redis;
  public sub!: Redis;
  private subscribedChannels = new Map<
    string,
    Array<(channel: string, message: string) => void>
  >();
  private nodeName: string | null = null;
  private ownsPubConnection = false;
  private readonly envService: EnvService;
  private readonly deps: { envService: EnvService; redis?: Redis };

  constructor(deps: { envService: EnvService; redis?: Redis }) {
    this.envService = deps.envService;
    this.deps = deps;
  }

  async init() {
    try {
      const sharedRedis = this.deps.redis;
      if (sharedRedis) {
        this.pub = sharedRedis;
        this.ownsPubConnection = false;
      } else {
        this.pub = new Redis(this.envService.get('REDIS_URI'));
        this.ownsPubConnection = true;
        this.pub.on('error', (err) => {
          console.error('[RedisPubSub] pub connection error:', err.message);
        });
      }
      this.sub = new Redis(this.envService.get('REDIS_URI'), {
        enableReadyCheck: false,
      });

      this.sub.on('error', (err) => {
        console.error('[RedisPubSub] sub connection error:', err.message);
      });

      await Promise.all([
        this.pub.ping(),
        new Promise<void>((resolve, reject) => {
          if (this.sub.status === 'ready') {
            resolve();
            return;
          }
          const timeout = setTimeout(
            () => reject(new Error('Redis sub timeout')),
            5000,
          );
          this.sub.once('ready', () => {
            clearTimeout(timeout);
            resolve();
          });
          this.sub.once('error', (err) => {
            clearTimeout(timeout);
            reject(err);
          });
        }),
      ]);

      this.sub.on('message', (channel: string, message: string) => {
        const handlers = this.subscribedChannels.get(channel);
        if (handlers) {
          for (const handler of handlers) {
            handler(channel, message);
          }
        }
      });
    } catch (error) {
      console.error('[RedisPubSub] Failed to initialize:', error);
      throw error;
    }
  }

  subscribeWithHandler(
    channel: string,
    handler: (channel: string, message: string) => void,
    retryCount = 0,
  ): boolean {
    if (!this.sub) {
      if (retryCount >= 50) {
        console.warn(
          `[RedisPubSubService] Gave up subscribing to ${channel} after ${retryCount} retries (Redis not available)`,
        );
        return false;
      }
      const delay = Math.min(
        100 * Math.pow(2, Math.min(retryCount, 10)),
        30000,
      );
      setTimeout(
        () => this.subscribeWithHandler(channel, handler, retryCount + 1),
        delay,
      );
      return false;
    }
    const decoratedChannel = this.decorateChannel(channel);
    const existing = this.subscribedChannels.get(decoratedChannel);
    if (existing) {
      existing.push(handler);
      return true;
    }

    this.subscribedChannels.set(decoratedChannel, [handler]);

    this.sub
      .subscribe(decoratedChannel)
      .then((): undefined => undefined)
      .catch((err) => {
        console.error(
          `[RedisPubSub] Subscribe error for ${decoratedChannel}:`,
          err.message,
        );
        const handlers = this.subscribedChannels.get(decoratedChannel) ?? [handler];
        this.subscribedChannels.delete(decoratedChannel);
        if (retryCount >= 50) {
          console.error(
            `[RedisPubSub] Giving up subscribing to ${decoratedChannel} after ${retryCount} retries`,
          );
          return;
        }
        const delay = Math.min(100 * Math.pow(2, Math.min(retryCount, 10)), 30000);
        setTimeout(() => {
          for (const registeredHandler of handlers) {
            this.subscribeWithHandler(channel, registeredHandler, retryCount + 1);
          }
        }, delay);
      });

    return true;
  }

  unsubscribeHandler(
    channel: string,
    handler: (channel: string, message: string) => void,
  ): void {
    const decoratedChannel = this.decorateChannel(channel);
    const handlers = this.subscribedChannels.get(decoratedChannel);
    if (!handlers) return;
    const next = handlers.filter((h) => h !== handler);
    if (next.length === 0) {
      this.subscribedChannels.delete(decoratedChannel);
      void this.sub?.unsubscribe?.(decoratedChannel)?.catch?.(() => {});
    } else {
      this.subscribedChannels.set(decoratedChannel, next);
    }
  }

  async publish(channel: string, payload: unknown) {
    try {
      const decoratedChannel = this.decorateChannel(channel);
      const message =
        typeof payload === 'string' ? payload : JSON.stringify(payload);

      await this.pub.publish(decoratedChannel, message);
    } catch (error) {
      console.error(`[RedisPubSub] Failed to publish to ${channel}:`, error);
      throw error;
    }
  }

  private decorateChannel(channel: string): string {
    const nodeName = this.getNodeName();
    if (!nodeName) {
      return channel;
    }
    return `${channel}:${nodeName}`;
  }

  isChannelForBase(receivedChannel: string, baseChannel: string): boolean {
    if (receivedChannel === baseChannel) {
      return true;
    }
    const nodeName = this.getNodeName();
    if (!nodeName) {
      return false;
    }
    return receivedChannel === `${baseChannel}:${nodeName}`;
  }

  private getNodeName(): string | null {
    if (this.nodeName !== null) {
      return this.nodeName;
    }
    this.nodeName = this.envService.get('NODE_NAME') || null;
    return this.nodeName;
  }

  onDestroy() {
    try {
      this.sub?.disconnect();
      if (this.ownsPubConnection) {
        this.pub?.disconnect();
      }
    } catch (error) {
      console.error('[RedisPubSub] Error during cleanup:', error);
    }
  }
}
