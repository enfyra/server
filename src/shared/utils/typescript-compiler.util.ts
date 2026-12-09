import type * as TypeScript from 'typescript';

const DEFAULT_IDLE_UNLOAD_MS = 30_000;

let cachedTs: typeof TypeScript | null = null;
let cachedResolvedPath: string | null = null;
let activeUsers = 0;
let unloadTimer: ReturnType<typeof setTimeout> | null = null;

function clearUnloadTimer(): void {
  if (unloadTimer !== null) {
    clearTimeout(unloadTimer);
    unloadTimer = null;
  }
}

function loadTypeScriptCompiler(): typeof TypeScript {
  clearUnloadTimer();
  if (cachedTs) return cachedTs;
  const resolvedPath = require.resolve('typescript');
  cachedResolvedPath = resolvedPath;
  cachedTs = require(resolvedPath) as typeof TypeScript;
  return cachedTs;
}

export function unloadTypeScriptCompiler(): boolean {
  clearUnloadTimer();
  if (activeUsers > 0) return false;
  const hadModule = cachedTs !== null;
  cachedTs = null;
  if (cachedResolvedPath && require.cache[cachedResolvedPath]) {
    delete require.cache[cachedResolvedPath];
  }
  return hadModule;
}

export function isTypeScriptCompilerLoaded(): boolean {
  return cachedTs !== null;
}

function scheduleIdleUnload(idleUnloadMs: number): void {
  clearUnloadTimer();
  if (idleUnloadMs <= 0) return;
  unloadTimer = setTimeout(() => {
    unloadTimer = null;
    unloadTypeScriptCompiler();
  }, idleUnloadMs);
  unloadTimer.unref?.();
}

export function withTypeScript<T>(
  fn: (ts: typeof TypeScript) => T,
  idleUnloadMs = DEFAULT_IDLE_UNLOAD_MS,
): T {
  activeUsers += 1;
  try {
    return fn(loadTypeScriptCompiler());
  } finally {
    activeUsers = Math.max(0, activeUsers - 1);
    if (activeUsers === 0) {
      scheduleIdleUnload(idleUnloadMs);
    }
  }
}
