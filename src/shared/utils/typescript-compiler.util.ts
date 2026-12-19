import type * as TypeScript from 'typescript';

const DEFAULT_IDLE_UNLOAD_MS = 60_000;

let cachedTs: typeof TypeScript | null = null;
let cachedResolvedPath: string | null = null;
let idleUnloadMs = DEFAULT_IDLE_UNLOAD_MS;
let idleUnloadTimer: ReturnType<typeof setTimeout> | null = null;
let activeDepth = 0;

function clearIdleUnloadTimer(): void {
  if (idleUnloadTimer) {
    clearTimeout(idleUnloadTimer);
    idleUnloadTimer = null;
  }
}

function scheduleIdleUnload(): void {
  clearIdleUnloadTimer();
  if (activeDepth > 0 || cachedTs === null || idleUnloadMs <= 0) return;
  idleUnloadTimer = setTimeout(() => {
    idleUnloadTimer = null;
    if (activeDepth === 0) {
      unloadTypeScriptCompiler();
    }
  }, idleUnloadMs);
  idleUnloadTimer.unref?.();
}

function loadTypeScriptCompiler(): typeof TypeScript {
  if (cachedTs) return cachedTs;
  const resolvedPath = require.resolve('typescript');
  cachedResolvedPath = resolvedPath;
  cachedTs = require(resolvedPath) as typeof TypeScript;
  return cachedTs;
}

export function setTypeScriptCompilerIdleUnloadMs(ms: number): void {
  idleUnloadMs = ms;
  if (idleUnloadTimer && activeDepth === 0) {
    scheduleIdleUnload();
  }
}

export function unloadTypeScriptCompiler(): boolean {
  clearIdleUnloadTimer();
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

export function withTypeScript<T>(fn: (ts: typeof TypeScript) => T): T {
  clearIdleUnloadTimer();
  activeDepth += 1;
  try {
    return fn(loadTypeScriptCompiler());
  } finally {
    activeDepth -= 1;
    if (activeDepth === 0) {
      scheduleIdleUnload();
    }
  }
}
