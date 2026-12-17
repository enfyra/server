import { afterEach, describe, expect, it, vi } from 'vitest';
import { GuardAlertService } from '../../src/engines/cache/services/guard-alert.service';

function makeAlert(overrides: Partial<{
  scope: 'ip' | 'user' | 'route' | 'operation';
  scopeKey: string;
  routePath: string;
  method: string;
  errorCode: string;
  guardName: string;
}> = {}) {
  return {
    scope: 'ip' as const,
    scopeKey: '1.2.3.4',
    routePath: '/orders',
    method: 'GET',
    errorCode: 'IP_BLOCKED',
    guardName: 'guard-a',
    ...overrides,
  };
}

describe('GuardAlertService', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('batches multiple alerts via insertMany and flushes single row via insert', async () => {
    const insert = vi.fn(async () => undefined);
    const insertMany = vi.fn(async () => []);
    const service = new GuardAlertService({
      queryBuilderService: { insert, insertMany } as any,
    });

    service.recordAlert(makeAlert({ scopeKey: '10.0.0.1' }));
    service.recordAlert(makeAlert({ scopeKey: '10.0.0.2' }));
    await service.flush();

    expect(insertMany).toHaveBeenCalledTimes(1);
    expect(insertMany).toHaveBeenCalledWith('enfyra_guard_alert', [
      makeAlert({ scopeKey: '10.0.0.1' }),
      makeAlert({ scopeKey: '10.0.0.2' }),
    ]);
    expect(insert).not.toHaveBeenCalled();

    service.recordAlert(makeAlert({ scopeKey: '10.0.0.3' }));
    await service.flush();

    expect(insert).toHaveBeenCalledTimes(1);
    expect(insert).toHaveBeenCalledWith(
      'enfyra_guard_alert',
      makeAlert({ scopeKey: '10.0.0.3' }),
    );
  });

  it('caps burst duplicates within the burst window and caps queue size at 1000', async () => {
    const insertMany = vi.fn(async () => []);
    const service = new GuardAlertService({
      queryBuilderService: { insert: vi.fn(), insertMany } as any,
    });

    for (let i = 0; i < 35; i++) {
      service.recordAlert(makeAlert({ scopeKey: 'same-ip' }));
    }
    await service.flush();
    const firstTotal = insertMany.mock.calls.reduce(
      (sum, call) => sum + call[1].length,
      0,
    );
    expect(firstTotal).toBe(20);

    insertMany.mockClear();
    let releaseFirst!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const insertGate = vi.fn(async () => {
      await gate;
    });
    const cappedService = new GuardAlertService({
      queryBuilderService: { insert: insertGate, insertMany } as any,
    });
    cappedService.recordAlert(makeAlert({ scopeKey: 'gate' }));
    const inFlightFlush = cappedService.flush();

    for (let i = 0; i < 1200; i++) {
      cappedService.recordAlert(makeAlert({ scopeKey: `ip-${i}` }));
    }
    expect((cappedService as any).queue).toHaveLength(1000);

    releaseFirst();
    await inFlightFlush;
    const totalFlushed = insertMany.mock.calls.reduce(
      (sum, call) => sum + call[1].length,
      0,
    );
    expect(totalFlushed).toBe(1000);
  });

  it('caps burst-tracking map cardinality, serializes flushes, swallows DB errors, and flushes onDestroy()', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    let release!: () => void;
    const blocked = new Promise<void>((resolve) => {
      release = resolve;
    });
    let fail = true;
    const insert = vi.fn(async () => {
      if (fail) {
        await blocked;
        throw new Error('db down');
      }
    });
    const service = new GuardAlertService({
      queryBuilderService: { insert, insertMany: vi.fn() } as any,
    });

    for (let i = 0; i < 2500; i++) {
      service.recordAlert(makeAlert({ scopeKey: `card-${i}` }));
    }
    expect((service as any).burstCounts.size).toBeLessThanOrEqual(2000);

    const f1 = service.flush();
    const f2 = service.flush();
    release();
    await expect(Promise.all([f1, f2])).resolves.toBeDefined();

    fail = false;
    service.recordAlert(makeAlert({ scopeKey: 'final-ip' }));
    await service.onDestroy();
    expect(insert).toHaveBeenCalledWith(
      'enfyra_guard_alert',
      makeAlert({ scopeKey: 'final-ip' }),
    );
  });
});
