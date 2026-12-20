import { Worker } from 'node:worker_threads';
import * as bcrypt from 'bcryptjs';

const BCRYPT_PASSWORD_LIMIT = 72;
const MAX_WORKERS = 2;
const IDLE_REAP_MS = 60_000;

type BcryptJob =
  | { id: number; op: 'hash'; password: string; saltRounds: number }
  | { id: number; op: 'compare'; password: string; hash: string };

type PendingBcryptTask = {
  job: BcryptJob;
  resolve: (value: any) => void;
  reject: (error: Error) => void;
};

type BcryptWorkerSlot = {
  worker: Worker;
  busy: boolean;
  active: PendingBcryptTask | null;
  idleTimer: ReturnType<typeof setTimeout> | null;
  disposed: boolean;
};

const WORKER_SCRIPT = `
const { parentPort, workerData } = require('node:worker_threads');
const bcrypt = require(workerData.bcryptjsPath);

parentPort.on('message', (msg) => {
  try {
    if (msg.op === 'hash') {
      const result = bcrypt.hashSync(msg.password, msg.saltRounds);
      parentPort.postMessage({ id: msg.id, ok: true, result });
    } else if (msg.op === 'compare') {
      const result = bcrypt.compareSync(msg.password, msg.hash);
      parentPort.postMessage({ id: msg.id, ok: true, result });
    } else {
      parentPort.postMessage({ id: msg.id, ok: false, error: 'Unsupported bcrypt operation' });
    }
  } catch (err) {
    parentPort.postMessage({ id: msg.id, ok: false, error: err && err.message ? err.message : String(err) });
  }
});
`;

export class BcryptService {
  private readonly slots: BcryptWorkerSlot[] = [];
  private readonly queue: PendingBcryptTask[] = [];
  private nextJobId = 1;
  private destroyed = false;
  private workerUnavailable = false;
  private resolvedBcryptPath: string | null = null;

  async hash(password: string, saltRounds = 10): Promise<string> {
    const normalized = this.normalize(password);
    if (this.destroyed || this.workerUnavailable) {
      return bcrypt.hash(normalized, saltRounds);
    }
    return this.runInWorker<string>(
      { id: this.nextJobId++, op: 'hash', password: normalized, saltRounds },
      () => bcrypt.hash(normalized, saltRounds),
    );
  }

  async compare(password: string, hash: string): Promise<boolean> {
    const normalized = this.normalize(password);
    if (this.destroyed || this.workerUnavailable) {
      return bcrypt.compare(normalized, hash);
    }
    return this.runInWorker<boolean>(
      { id: this.nextJobId++, op: 'compare', password: normalized, hash },
      () => bcrypt.compare(normalized, hash),
    );
  }

  async onDestroy(): Promise<void> {
    this.destroyed = true;
    const pending = this.queue.splice(0);
    for (const task of pending) {
      task.reject(new Error('BcryptService is shutting down'));
    }
    const slots = this.slots.splice(0);
    await Promise.all(
      slots.map(async (slot) => {
        slot.disposed = true;
        if (slot.idleTimer) {
          clearTimeout(slot.idleTimer);
          slot.idleTimer = null;
        }
        if (slot.active) {
          const active = slot.active;
          slot.active = null;
          active.reject(new Error('BcryptService is shutting down'));
        }
        try {
          await slot.worker.terminate();
        } catch {}
      }),
    );
  }

  private normalize(password: string): string {
    if (password.length <= BCRYPT_PASSWORD_LIMIT) return password;
    return password.slice(0, BCRYPT_PASSWORD_LIMIT);
  }

  private resolveBcryptPath(): string {
    if (!this.resolvedBcryptPath) {
      this.resolvedBcryptPath = require.resolve('bcryptjs');
    }
    return this.resolvedBcryptPath;
  }

  private runInWorker<T>(job: BcryptJob, fallback: () => Promise<T>): Promise<T> {
    const idleSlot = this.slots.find((slot) => !slot.disposed && !slot.busy);
    if (idleSlot) {
      return this.dispatch(idleSlot, job);
    }
    if (this.slots.length < MAX_WORKERS) {
      const created = this.spawnWorker();
      if (created) {
        return this.dispatch(created, job);
      }
      return fallback();
    }
    return new Promise<T>((resolve, reject) => {
      this.queue.push({ job, resolve, reject });
    });
  }

  private spawnWorker(): BcryptWorkerSlot | null {
    try {
      const worker = new Worker(WORKER_SCRIPT, {
        eval: true,
        workerData: { bcryptjsPath: this.resolveBcryptPath() },
      });
      const slot: BcryptWorkerSlot = {
        worker,
        busy: false,
        active: null,
        idleTimer: null,
        disposed: false,
      };
      worker.on('message', (msg: { id: number; ok: boolean; result?: any; error?: string }) => {
        const active = slot.active;
        slot.active = null;
        slot.busy = false;
        if (active && msg.id === active.job.id) {
          if (msg.ok) active.resolve(msg.result);
          else active.reject(new Error(msg.error || 'Bcrypt worker error'));
        }
        this.drainOrIdle(slot);
      });
      const handleFailure = (error: Error) => {
        if (slot.disposed) return;
        this.removeSlot(slot);
        const active = slot.active;
        slot.active = null;
        slot.busy = false;
        if (active) active.reject(error);
        this.pumpQueue();
      };
      worker.on('error', (error) => handleFailure(error instanceof Error ? error : new Error(String(error))));
      worker.on('exit', (code) => {
        if (code !== 0) handleFailure(new Error(`Bcrypt worker exited with code ${code}`));
        else if (!slot.disposed) this.removeSlot(slot);
      });
      this.slots.push(slot);
      return slot;
    } catch {
      this.workerUnavailable = true;
      return null;
    }
  }

  private removeSlot(slot: BcryptWorkerSlot): void {
    slot.disposed = true;
    if (slot.idleTimer) {
      clearTimeout(slot.idleTimer);
      slot.idleTimer = null;
    }
    const idx = this.slots.indexOf(slot);
    if (idx !== -1) this.slots.splice(idx, 1);
  }

  private dispatch<T>(slot: BcryptWorkerSlot, job: BcryptJob): Promise<T> {
    if (slot.idleTimer) {
      clearTimeout(slot.idleTimer);
      slot.idleTimer = null;
    }
    slot.busy = true;
    slot.worker.ref();
    return new Promise<T>((resolve, reject) => {
      slot.active = { job, resolve, reject };
      try {
        slot.worker.postMessage(job);
      } catch (err) {
        slot.active = null;
        slot.busy = false;
        this.removeSlot(slot);
        reject(err instanceof Error ? err : new Error(String(err)));
        this.pumpQueue();
      }
    });
  }

  private drainOrIdle(slot: BcryptWorkerSlot): void {
    if (slot.disposed || this.destroyed) return;
    const next = this.queue.shift();
    if (next) {
      void this.dispatch(slot, next.job).then(next.resolve, next.reject);
      return;
    }
    slot.worker.unref();
    if (slot.idleTimer) clearTimeout(slot.idleTimer);
    slot.idleTimer = setTimeout(() => {
      if (slot.busy || slot.disposed) return;
      this.removeSlot(slot);
      void slot.worker.terminate().catch(() => {});
    }, IDLE_REAP_MS);
    slot.idleTimer.unref?.();
  }

  private pumpQueue(): void {
    while (this.queue.length > 0 && !this.destroyed) {
      const idleSlot = this.slots.find((slot) => !slot.disposed && !slot.busy);
      if (idleSlot) {
        const next = this.queue.shift()!;
        void this.dispatch(idleSlot, next.job).then(next.resolve, next.reject);
        continue;
      }
      if (this.slots.length < MAX_WORKERS) {
        const created = this.spawnWorker();
        if (!created) {
          const rest = this.queue.splice(0);
          for (const task of rest) {
            const p =
              task.job.op === 'hash'
                ? bcrypt.hash(task.job.password, task.job.saltRounds)
                : bcrypt.compare(task.job.password, task.job.hash);
            void p.then(task.resolve, task.reject);
          }
          return;
        }
        const next = this.queue.shift()!;
        void this.dispatch(created, next.job).then(next.resolve, next.reject);
        continue;
      }
      return;
    }
  }
}
