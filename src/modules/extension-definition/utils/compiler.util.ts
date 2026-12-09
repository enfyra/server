import { fork } from 'child_process';
import { existsSync } from 'fs';
import { join } from 'path';
import { StringDecoder } from 'string_decoder';
import { BadRequestException } from '../../../domain/exceptions';

const COMPILER_ENV_KEYS = ['PATH', 'HOME', 'NODE_ENV', 'TMPDIR', 'LANG'] as const;
const DEFAULT_EXTENSION_BUILD_TIMEOUT_MS = 60_000;
const FORCE_KILL_GRACE_MS = 250;
const STDERR_TAIL_MAX_CHARS = 8_192;

interface ExtensionCompilerWorkerResult {
  ok: boolean;
  compiledCode?: string;
  message?: string;
}

interface BuildExtensionOptions {
  timeoutMs?: number;
}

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

export function sanitizeExtensionBuildName(extensionId: string): string {
  const normalized =
    typeof extensionId === 'string' ? extensionId.trim() : 'extension';
  const safeName = normalized.replace(/[^A-Za-z0-9_-]/g, '_').slice(0, 80);
  return safeName || 'extension';
}

async function buildExtensionWithVite(
  vueContent: string,
  extensionId: string,
  options?: BuildExtensionOptions,
): Promise<string> {
  const workerPath = resolveWorkerScriptPath();
  const projectRoot = process.cwd();
  const rawTimeout = options?.timeoutMs;
  const timeoutMs =
    typeof rawTimeout === 'number' && Number.isFinite(rawTimeout) && rawTimeout > 0
      ? Math.trunc(rawTimeout)
      : DEFAULT_EXTENSION_BUILD_TIMEOUT_MS;

  return new Promise<string>((resolvePromise, rejectPromise) => {
    const child = fork(workerPath, [], {
      cwd: projectRoot,
      stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
      env: createCompilerWorkerEnv(),
      execArgv: [],
    });

    let settled = false;
    let stderrTail = '';
    const stderrDecoder = new StringDecoder('utf8');

    const terminateChild = () => {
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
    };

    const fail = (message: string) => {
      if (settled) return;
      settled = true;
      clearTimeout(buildTimer);
      terminateChild();
      rejectPromise(new BadRequestException(`Failed to build extension: ${message}`));
    };

    const succeed = (compiledCode: string) => {
      if (settled) return;
      settled = true;
      clearTimeout(buildTimer);
      try {
        child.disconnect();
      } catch {}
      const exitFallback = setTimeout(terminateChild, FORCE_KILL_GRACE_MS);
      exitFallback.unref?.();
      child.once('exit', () => clearTimeout(exitFallback));
      resolvePromise(compiledCode);
    };

    const buildTimer = setTimeout(() => {
      fail(`Extension build timed out after ${timeoutMs}ms`);
    }, timeoutMs);
    buildTimer.unref?.();

    child.stderr?.on('data', (chunk: Buffer) => {
      stderrTail = (stderrTail + stderrDecoder.write(chunk)).slice(
        -STDERR_TAIL_MAX_CHARS,
      );
    });
    child.stderr?.on('end', () => {
      stderrTail = (stderrTail + stderrDecoder.end()).slice(
        -STDERR_TAIL_MAX_CHARS,
      );
    });

    child.on('message', (raw: unknown) => {
      const msg = raw as ExtensionCompilerWorkerResult | null;
      if (msg && msg.ok === true && typeof msg.compiledCode === 'string') {
        succeed(msg.compiledCode);
        return;
      }
      fail(msg?.message || 'Unknown error');
    });

    child.on('error', (error) => {
      fail(error.message || 'Extension compiler worker error');
    });

    child.on('exit', (code, signal) => {
      if (settled) return;
      const detail =
        stderrTail.trim() ||
        (signal ? `exited with signal ${signal}` : `exited with code ${code ?? 'unknown'}`);
      fail(detail);
    });

    child.send(
      {
        vueContent,
        extensionId,
        projectRoot,
      },
      (error) => {
        if (error) {
          fail(error.message || 'Failed to dispatch extension build');
        }
      },
    );
  });
}

export { buildExtensionWithVite };
