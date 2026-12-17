import { QueryBuilderService } from '@enfyra/kernel';
import type { GuardAlertInput } from '../types/guard.types';

export type { GuardAlertInput } from '../types/guard.types';

const MAX_QUEUE_SIZE = 1000;
const BATCH_SIZE = 100;
const FLUSH_INTERVAL_MS = 500;
const BURST_WINDOW_MS = 10_000;
const MAX_PER_KEY_PER_WINDOW = 20;
const MAX_BURST_KEYS = 2000;
const MAX_BACKOFF_MS = 30_000;

interface BurstBucket {
  windowStart: number;
  count: number;
}

export class GuardAlertService {
  private readonly queryBuilderService: QueryBuilderService;
  private readonly queue: GuardAlertInput[] = [];
  private readonly burstCounts = new Map<string, BurstBucket>();
  private flushTimer: ReturnType<typeof setTimeout> | undefined;
  private activeFlush: Promise<void> | null = null;
  private consecutiveFailures = 0;
  private destroyed = false;

  constructor(deps: { queryBuilderService: QueryBuilderService }) {
    this.queryBuilderService = deps.queryBuilderService;
  }

  /**
   * Fire-and-forget: queues alert row for batched persistence to enfyra_guard_alert.
   * Drops excessive bursts and queue overflows; never throws.
   */
  recordAlert(input: GuardAlertInput): void {
    const now = Date.now();
    if (!this.allowByBurstCap(input, now)) return;
    if (this.queue.length >= MAX_QUEUE_SIZE) return;

    this.queue.push({
      scope: input.scope,
      scopeKey: input.scopeKey,
      routePath: input.routePath,
      method: input.method,
      errorCode: input.errorCode,
      guardName: input.guardName,
    });

    if (this.queue.length >= BATCH_SIZE && this.consecutiveFailures === 0) {
      this.clearFlushTimer();
      void this.flush();
      return;
    }

    this.scheduleFlush();
  }

  async flush(): Promise<void> {
    if (this.activeFlush) {
      return this.activeFlush;
    }
    this.activeFlush = this.drainQueue().finally(() => {
      this.activeFlush = null;
    });
    return this.activeFlush;
  }

  async onDestroy(): Promise<void> {
    this.destroyed = true;
    this.clearFlushTimer();
    await this.flush();
    this.clearFlushTimer();
  }

  private scheduleFlush(delayMs = FLUSH_INTERVAL_MS): void {
    if (this.destroyed || this.flushTimer) return;
    this.flushTimer = setTimeout(() => {
      this.flushTimer = undefined;
      void this.flush();
    }, delayMs);
    this.flushTimer.unref?.();
  }

  private clearFlushTimer(): void {
    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = undefined;
    }
  }

  private allowByBurstCap(input: GuardAlertInput, now: number): boolean {
    const key = `${input.guardName}|${input.scope}|${input.scopeKey}|${input.routePath}|${input.method}|${input.errorCode}`;
    const existing = this.burstCounts.get(key);
    if (existing && now - existing.windowStart < BURST_WINDOW_MS) {
      if (existing.count >= MAX_PER_KEY_PER_WINDOW) {
        return false;
      }
      existing.count++;
      return true;
    }

    if (!existing && this.burstCounts.size >= MAX_BURST_KEYS) {
      for (const [candidateKey, bucket] of this.burstCounts.entries()) {
        if (now - bucket.windowStart >= BURST_WINDOW_MS) {
          this.burstCounts.delete(candidateKey);
        }
      }
      while (this.burstCounts.size >= MAX_BURST_KEYS) {
        const oldestKey = this.burstCounts.keys().next().value;
        if (oldestKey === undefined) break;
        this.burstCounts.delete(oldestKey);
      }
    }

    this.burstCounts.set(key, { windowStart: now, count: 1 });
    return true;
  }

  private async drainQueue(): Promise<void> {
    while (this.queue.length > 0) {
      const batch = this.queue.splice(0, BATCH_SIZE);
      try {
        if (
          batch.length > 1 &&
          typeof this.queryBuilderService.insertMany === 'function'
        ) {
          await this.queryBuilderService.insertMany('enfyra_guard_alert', batch);
        } else {
          for (const row of batch) {
            await this.queryBuilderService.insert('enfyra_guard_alert', row);
          }
        }
        this.consecutiveFailures = 0;
      } catch (err: any) {
        this.consecutiveFailures++;
        console.error(
          `[GuardAlert] Failed to persist alert (dropped=${batch.length}):`,
          err?.message || err,
        );
        if (!this.destroyed && this.queue.length > 0) {
          this.scheduleFlush(
            Math.min(
              MAX_BACKOFF_MS,
              FLUSH_INTERVAL_MS * 2 ** Math.min(this.consecutiveFailures, 6),
            ),
          );
        }
        break;
      }
    }
  }
}
