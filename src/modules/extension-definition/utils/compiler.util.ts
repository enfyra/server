import { fork, type ChildProcess } from 'child_process';
import { existsSync } from 'fs';
import { join } from 'path';
import { StringDecoder } from 'string_decoder';
import { BadRequestException } from '../../../domain/exceptions';

const COMPILER_ENV_KEYS = ['PATH', 'HOME', 'NODE_ENV', 'TMPDIR', 'LANG'] as const;
const DEFAULT_EXTENSION_BUILD_TIMEOUT_MS = 60_000;
const FORCE_KILL_GRACE_MS = 250;
const WORKER_IDLE_REAP_MS = 60_000;
const WORKER_MAX_JOBS = 25;
const MAX_WARM_WORKERS = 1;
const STDERR_TAIL_MAX_CHARS = 8_192;

interface ExtensionCompilerWorkerResult {
  jobId?: number;
  ok: boolean;
  compiledCode?: string;
  message?: string;
}

interface BuildExtensionOptions {
  timeoutMs?: number;
}

interface PendingJob {
  jobId: number;
  vueContent: string;
  extensionId: string;
  projectRoot: string;
  timeoutMs: number;
  resolve: (compiledCode: string) => void;
  reject: (error: Error) => void;
}

interface WarmCompilerWorker {
  child: ChildProcess;
  busy: boolean;
  jobsCompleted: number;
  idleTimer: ReturnType<typeof setTimeout> | null;
  activeJob: PendingJob | null;
  activeTimer: ReturnType<typeof setTimeout> | null;
  stderrTail: string;
  stderrDecoder: StringDecoder;
  disposed: boolean;
}

let nextJobId = 1;
const workers: WarmCompilerWorker[] = [];
const jobQueue: PendingJob[] = [];

function createCompilerWorkerEnv(): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {};
  for (const key of COMPILER_ENV_KEYS) {
    const value = process.env[key];
    if (value !== undefined) env[key] = value;
  }
  return env;
}

function resolveWorkerScriptPath(): string {
  const localWorkerPath = join(__dirname, 'extension-compiler.worker.js');
  if (existsSync(localWorkerPath)) return localWorkerPath;
  throw new Error(
    `Extension compiler worker not found at ${localWorkerPath}`,
  );
}

function clearWorkerTimers(worker: WarmCompilerWorker): void {
  if (worker.idleTimer) {
    clearTimeout(worker.idleTimer);
    worker.idleTimer = null;
  }
  if (worker.activeTimer) {
    clearTimeout(worker.activeTimer);
    worker.activeTimer = null;
  }
}

function terminateWorker(worker: WarmCompilerWorker): void {
  if (worker.disposed) return;
  worker.disposed = true;
  clearWorkerTimers(worker);
  const idx = workers.indexOf(worker);
  if (idx !== -1) workers.splice(idx, 1);

  const child = worker.child;
  if (child.exitCode !== null || child.signalCode !== null) return;
  try {
    child.disconnect();
  } catch {}
  try {
    child.kill('SIGTERM');
  } catch {}
  const forceTimer = setTimeout(() => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    try {
      child.kill('SIGKILL');
    } catch {}
  }, FORCE_KILL_GRACE_MS);
  forceTimer.unref?.();
}

function scheduleIdleReap(worker: WarmCompilerWorker): void {
  if (worker.disposed || worker.busy) return;
  if (worker.idleTimer) clearTimeout(worker.idleTimer);
  worker.idleTimer = setTimeout(() => {
    worker.idleTimer = null;
    if (!worker.busy) {
      terminateWorker(worker);
    }
  }, WORKER_IDLE_REAP_MS);
  worker.idleTimer.unref?.();
}

function failActiveJob(worker: WarmCompilerWorker, message: string): void {
  const job = worker.activeJob;
  worker.activeJob = null;
  worker.busy = false;
  if (worker.activeTimer) {
    clearTimeout(worker.activeTimer);
    worker.activeTimer = null;
  }
  if (job) {
    job.reject(new BadRequestException(`Failed to build extension: ${message}`));
  }
}

function spawnWarmWorker(projectRoot: string): WarmCompilerWorker {
  const workerPath = resolveWorkerScriptPath();
  const child = fork(workerPath, [], {
    cwd: projectRoot,
    stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
    env: createCompilerWorkerEnv(),
    execArgv: [],
  });
  child.unref?.();

  const worker: WarmCompilerWorker = {
    child,
    busy: false,
    jobsCompleted: 0,
    idleTimer: null,
    activeJob: null,
    activeTimer: null,
    stderrTail: '',
    stderrDecoder: new StringDecoder('utf8'),
    disposed: false,
  };

  child.stderr?.on('data', (chunk: Buffer) => {
    worker.stderrTail = (
      worker.stderrTail + worker.stderrDecoder.write(chunk)
    ).slice(-STDERR_TAIL_MAX_CHARS);
  });
  child.stderr?.on('end', () => {
    worker.stderrTail = (
      worker.stderrTail + worker.stderrDecoder.end()
    ).slice(-STDERR_TAIL_MAX_CHARS);
  });

  child.on('message', (raw: unknown) => {
    const msg = raw as ExtensionCompilerWorkerResult | null;
    const job = worker.activeJob;
    if (!job || (msg?.jobId !== undefined && msg.jobId !== job.jobId)) return;

    worker.activeJob = null;
    worker.busy = false;
    worker.jobsCompleted += 1;
    if (worker.activeTimer) {
      clearTimeout(worker.activeTimer);
      worker.activeTimer = null;
    }

    if (msg && msg.ok === true && typeof msg.compiledCode === 'string') {
      job.resolve(msg.compiledCode);
    } else {
      job.reject(
        new BadRequestException(
          `Failed to build extension: ${msg?.message || 'Unknown error'}`,
        ),
      );
    }

    if (worker.jobsCompleted >= WORKER_MAX_JOBS) {
      terminateWorker(worker);
    } else {
      scheduleIdleReap(worker);
    }
    drainQueue();
  });

  child.on('error', (error) => {
    failActiveJob(worker, error.message || 'Extension compiler worker error');
    terminateWorker(worker);
    drainQueue();
  });

  child.on('exit', (code, signal) => {
    const detail =
      worker.stderrTail.trim() ||
      (signal
        ? `exited with signal ${signal}`
        : `exited with code ${code ?? 'unknown'}`);
    failActiveJob(worker, detail);
    terminateWorker(worker);
    drainQueue();
  });

  workers.push(worker);
  return worker;
}

function dispatchJob(worker: WarmCompilerWorker, job: PendingJob): void {
  if (worker.idleTimer) {
    clearTimeout(worker.idleTimer);
    worker.idleTimer = null;
  }
  worker.busy = true;
  worker.activeJob = job;
  worker.stderrTail = '';

  worker.activeTimer = setTimeout(() => {
    failActiveJob(worker, `Extension build timed out after ${job.timeoutMs}ms`);
    terminateWorker(worker);
    drainQueue();
  }, job.timeoutMs);
  worker.activeTimer.unref?.();

  worker.child.send(
    {
      jobId: job.jobId,
      vueContent: job.vueContent,
      extensionId: job.extensionId,
      projectRoot: job.projectRoot,
    },
    (error) => {
      if (error) {
        failActiveJob(worker, error.message || 'Failed to dispatch extension build');
        terminateWorker(worker);
        drainQueue();
      }
    },
  );
}

function drainQueue(): void {
  while (jobQueue.length > 0) {
    const idleWorker = workers.find((w) => !w.disposed && !w.busy);
    if (idleWorker) {
      const next = jobQueue.shift()!;
      dispatchJob(idleWorker, next);
      continue;
    }
    if (workers.length < MAX_WARM_WORKERS) {
      const next = jobQueue.shift()!;
      const created = spawnWarmWorker(next.projectRoot);
      dispatchJob(created, next);
      continue;
    }
    break;
  }
}

export function sanitizeExtensionBuildName(extensionId: string): string {
  const normalized =
    typeof extensionId === 'string' ? extensionId.trim() : 'extension';
  const safeName = normalized.replace(/[^A-Za-z0-9_-]/g, '_').slice(0, 80);
  return safeName || 'extension';
}

export function shutdownExtensionCompilerWorkers(): void {
  for (const worker of [...workers]) {
    failActiveJob(worker, 'Extension compiler shutting down');
    terminateWorker(worker);
  }
  while (jobQueue.length > 0) {
    const pending = jobQueue.shift()!;
    pending.reject(
      new BadRequestException('Failed to build extension: Extension compiler shutting down'),
    );
  }
}

process.once('exit', () => {
  shutdownExtensionCompilerWorkers();
});

async function buildExtensionWithVite(
  vueContent: string,
  extensionId: string,
  options?: BuildExtensionOptions,
): Promise<string> {
  const projectRoot = process.cwd();
  const rawTimeout = options?.timeoutMs;
  const timeoutMs =
    typeof rawTimeout === 'number' && Number.isFinite(rawTimeout) && rawTimeout > 0
      ? Math.trunc(rawTimeout)
      : DEFAULT_EXTENSION_BUILD_TIMEOUT_MS;

  return new Promise<string>((resolvePromise, rejectPromise) => {
    jobQueue.push({
      jobId: nextJobId++,
      vueContent,
      extensionId,
      projectRoot,
      timeoutMs,
      resolve: resolvePromise,
      reject: rejectPromise,
    });
    drainQueue();
  });
}

export { buildExtensionWithVite };
