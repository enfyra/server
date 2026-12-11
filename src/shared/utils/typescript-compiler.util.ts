import type * as TypeScript from 'typescript';

let cachedTs: typeof TypeScript | null = null;
let cachedResolvedPath: string | null = null;

function loadTypeScriptCompiler(): typeof TypeScript {
  if (cachedTs) return cachedTs;
  const resolvedPath = require.resolve('typescript');
  cachedResolvedPath = resolvedPath;
  cachedTs = require(resolvedPath) as typeof TypeScript;
  return cachedTs;
}

export function unloadTypeScriptCompiler(): boolean {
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
  return fn(loadTypeScriptCompiler());
}
