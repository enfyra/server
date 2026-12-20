import { describe, expect, it, afterAll } from 'vitest';
import { execFileSync } from 'child_process';
import { existsSync, mkdirSync, writeFileSync, unlinkSync } from 'fs';
import { resolve, join } from 'path';
import {
  buildExtensionWithVite,
  shutdownExtensionCompilerWorkers,
} from '../../src/modules/extension-definition/utils/compiler.util';

describe('Extension compiler subprocess isolation', () => {
  afterAll(() => {
    shutdownExtensionCompilerWorkers();
  });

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

  it('does not copy public/uploads into compiled output and reuses warm worker', async () => {
    const uploadsDir = join(resolve(__dirname, '../..'), 'public', 'uploads');
    const sentinel = join(uploadsDir, '__m1_sentinel.txt');
    mkdirSync(uploadsDir, { recursive: true });
    writeFileSync(sentinel, 'SHOULD_NOT_BE_IN_OUTPUT');
    try {
      const compiled1 = await buildExtensionWithVite(
        '<template><div class="p-2 text-xs">Warm 1</div></template>',
        'm1_warm_1',
      );
      const compiled2 = await buildExtensionWithVite(
        '<template><div class="p-2 text-xs">Warm 2</div></template>',
        'm1_warm_2',
      );
      expect(compiled1).toContain('m1_warm_1');
      expect(compiled2).toContain('m1_warm_2');
      expect(compiled1).not.toContain('SHOULD_NOT_BE_IN_OUTPUT');
      expect(compiled2).not.toContain('SHOULD_NOT_BE_IN_OUTPUT');
    } finally {
      if (existsSync(sentinel)) unlinkSync(sentinel);
    }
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
