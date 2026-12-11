import { describe, expect, it } from 'vitest';
import { execFileSync } from 'child_process';
import { resolve } from 'path';
import {
  isTypeScriptCompilerLoaded,
  unloadTypeScriptCompiler,
  withTypeScript,
} from '../../src/shared/utils/typescript-compiler.util';
import { transformTemplateSyntax } from '../../src/shared/utils/template-syntax.util';
import { compileScriptSource } from '../../src/shared/utils/script-code.util';

describe('Lazy TypeScript compiler lifecycle', () => {
  it('does not load typescript when importing script-code and template-syntax utils', () => {
    const serverRoot = resolve(__dirname, '../..');
    const output = execFileSync(
      process.execPath,
      [
        '--no-node-snapshot',
        '-e',
        `
          const path = require('path');
          require('tsx/cjs');
          const { transformTemplateSyntax } = require(path.resolve('src/shared/utils/template-syntax.util.ts'));
          require(path.resolve('src/shared/utils/script-code.util.ts'));
          const transformedPlain = transformTemplateSyntax('return 1 + 2;');
          const transformedMacroNoSlash = transformTemplateSyntax('return @BODY.id;');
          const tsLoaded = Object.keys(require.cache).some((key) =>
            /[\\\\/]typescript[\\\\/]/.test(key)
          );
          console.log(JSON.stringify({ transformedPlain, transformedMacroNoSlash, tsLoaded }));
        `,
      ],
      { cwd: serverRoot, encoding: 'utf8', timeout: 15_000 },
    );
    const parsed = JSON.parse(output.trim().split('\n').pop()!);
    expect(parsed.transformedPlain).toBe('return 1 + 2;');
    expect(parsed.transformedMacroNoSlash).toBe('return $ctx.$body.id;');
    expect(parsed.tsLoaded).toBe(false);
  }, 20_000);

  it('reuses a single loaded typescript instance without idle require.cache eviction', async () => {
    unloadTypeScriptCompiler();
    expect(isTypeScriptCompilerLoaded()).toBe(false);

    const firstInstance = withTypeScript((ts) => ts);
    expect(typeof firstInstance.version).toBe('string');
    expect(isTypeScriptCompilerLoaded()).toBe(true);

    await new Promise((resolveTimer) => setTimeout(resolveTimer, 80));
    expect(isTypeScriptCompilerLoaded()).toBe(true);

    const secondInstance = withTypeScript((ts) => ts);
    expect(secondInstance).toBe(firstInstance);

    const compiled = compileScriptSource(
      'const value: number = @BODY.count; return value;',
      'typescript',
    );
    expect(compiled).toContain('const value = $ctx.$body.count;');
    expect(isTypeScriptCompilerLoaded()).toBe(true);
    unloadTypeScriptCompiler();
    expect(isTypeScriptCompilerLoaded()).toBe(false);
  }, 15_000);

  it('still protects regex literals containing macros by loading TypeScript on demand', () => {
    unloadTypeScriptCompiler();
    const transformed = transformTemplateSyntax(
      'const re = /@BODY|#users|%pkg/g; return @BODY;',
    );
    expect(transformed).toBe(
      'const re = /@BODY|#users|%pkg/g; return $ctx.$body;',
    );
    expect(isTypeScriptCompilerLoaded()).toBe(true);
    unloadTypeScriptCompiler();
  });
});
