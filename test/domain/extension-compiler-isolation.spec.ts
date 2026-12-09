import { describe, expect, it } from 'vitest';
import { execFileSync } from 'child_process';
import { resolve } from 'path';
import { buildExtensionWithVite } from '../../src/modules/extension-definition/utils/compiler.util';

describe('Extension compiler subprocess isolation', () => {
  it('does not load vite, vue, or tailwindcss into the parent server process on module import', () => {
    const serverRoot = resolve(__dirname, '../..');
    const output = execFileSync(
      process.execPath,
      [
        '--no-node-snapshot',
        '-e',
        `
          const path = require('path');
          require('tsx/cjs');
          require(path.resolve('src/modules/extension-definition/utils/processor.util.ts'));
          const loaded = Object.keys(require.cache).filter((key) =>
            /[\\\\/](vite|tailwindcss|@vitejs[\\\\/]plugin-vue|@vue[\\\\/]compiler-sfc)[\\\\/]/.test(key)
          );
          console.log(JSON.stringify({ loaded }));
        `,
      ],
      { cwd: serverRoot, encoding: 'utf8', timeout: 15_000 },
    );
    const parsed = JSON.parse(output.trim().split('\n').pop()!);
    expect(parsed.loaded).toEqual([]);
  }, 20_000);

  it('compiles a Vue SFC with Tailwind utilities in a short-lived child process', async () => {
    const compiled = await buildExtensionWithVite(
      '<template><div class="p-4 text-sm font-semibold">Isolated</div></template>',
      'isolated_test_ext',
    );
    expect(compiled).toContain('isolated_test_ext');
    expect(compiled).toContain('__extensionCss');
  }, 30_000);

  it('enforces the build timeout and surfaces BadRequestException', async () => {
    await expect(
      buildExtensionWithVite(
        '<template><div>Timeout test</div></template>',
        'timeout_ext',
        { timeoutMs: 1 },
      ),
    ).rejects.toThrow(/timed out/i);
  }, 15_000);
});
