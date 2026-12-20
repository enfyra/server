import { performance } from 'node:perf_hooks';
import { describe, expect, it } from 'vitest';
import { BcryptService } from '../../src/domain/auth/services/bcrypt.service';

describe('BcryptService worker-thread offload', () => {
  it('hashes and compares passwords identically including 72-char truncation', async () => {
    const service = new BcryptService();
    try {
      const base = 'A'.repeat(72);
      const hash = await service.hash(`${base}IGNORED_SUFFIX`, 8);
      expect(hash).toMatch(/^\$2[ab]\$08\$/);
      await expect(service.compare(base, hash)).resolves.toBe(true);
      await expect(service.compare(`${base}DIFFERENT_SUFFIX`, hash)).resolves.toBe(true);
      await expect(service.compare('wrong', hash)).resolves.toBe(false);
    } finally {
      await service.onDestroy();
    }
  });

  it('keeps the main event loop responsive during concurrent compares', async () => {
    const service = new BcryptService();
    try {
      const password = 'EventLoopCheck!123';
      const hash = await service.hash(password, 10);
      await service.compare(password, hash);

      let maxDriftMs = 0;
      let last = performance.now();
      const timer = setInterval(() => {
        const now = performance.now();
        const drift = now - last - 5;
        if (drift > maxDriftMs) maxDriftMs = drift;
        last = now;
      }, 5);

      const results = await Promise.all(
        Array.from({ length: 6 }, () => service.compare(password, hash)),
      );
      clearInterval(timer);

      expect(results).toEqual([true, true, true, true, true, true]);
      expect(maxDriftMs).toBeLessThan(80);
    } finally {
      await service.onDestroy();
    }
  });

  it('rejects cleanly when destroyed and cleans up workers', async () => {
    const service = new BcryptService();
    const pending = service.hash('shutdown-test', 10);
    await Promise.all([
      expect(pending).rejects.toThrow(/shutting down/i),
      service.onDestroy(),
    ]);
  });
});
