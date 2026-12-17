import { describe, expect, it, vi } from 'vitest';
import { createHash } from 'node:crypto';
import {
  buildSharedHelperPrelude,
  buildSharedHelperRuntime,
  wrapWithSharedHelpers,
} from '../../src/shared/utils/shared-helper-runtime.util';
import { extractLiteralRequirePackages } from '../../src/shared/utils/script-code.util';
import { RuntimeScriptExecutorService } from '../../src/engines/cache/services/runtime-script-executor.service';

describe('Server helper runtime composition', () => {
  it('rejects invalid names, duplicate names and enabled empty definitions', () => {
    expect(() =>
      buildSharedHelperRuntime([
        { name: '__proto__', isEnabled: true, code: 'return true;' },
      ]),
    ).toThrow(/name/i);
    expect(() =>
      buildSharedHelperRuntime([
        { name: 'echo', isEnabled: false, code: '' },
        { name: 'echo', isEnabled: false, code: '' },
      ]),
    ).toThrow(/duplicate/i);
    expect(() =>
      buildSharedHelperRuntime([{ name: 'echo', isEnabled: true, code: '' }]),
    ).toThrow(/definition/i);
  });

  it('enforces the installed executor definition and combined script bounds', () => {
    expect(() =>
      buildSharedHelperRuntime(
        Array.from({ length: 1025 }, (_, i) => ({
          name: `helper_${i}`,
          isEnabled: false,
          code: '',
        })),
      ),
    ).toThrow(/definition limit/i);
    expect(() =>
      buildSharedHelperRuntime([
        {
          name: 'huge',
          isEnabled: true,
          code: ' '.repeat(4 * 1024 * 1024) + 'return true;',
        },
      ]),
    ).toThrow(/script limit/i);
    const runtime = buildSharedHelperRuntime([
      { name: 'echo', isEnabled: true, code: 'return $ctx.$params;' },
    ]);
    expect(() =>
      wrapWithSharedHelpers(' '.repeat(4 * 1024 * 1024), runtime, true),
    ).toThrow(/script limit/i);
  });

  it('retains disabled metadata without embedding disabled source', () => {
    const runtime = buildSharedHelperRuntime([
      { name: 'draft', isEnabled: false, code: 'not valid code!' },
    ]);
    expect(runtime).toContain('enabled: false');
    expect(runtime).not.toContain('not valid code!');
  });

  it('builds a strict-mode prelude registering the runtime on Symbol.for', () => {
    const runtime = buildSharedHelperRuntime([
      { name: 'echo', isEnabled: true, code: 'return $ctx.$params;' },
    ]);
    const prelude = buildSharedHelperPrelude(runtime);
    expect(prelude.startsWith("'use strict';\n")).toBe(true);
    expect(prelude).toContain('Symbol.for("enfyra.shared-helper-runtime")');
    expect(prelude).toContain(runtime);
  });

  it('extracts only literal require() package names', () => {
    const code = `
      // require("commented_pkg")
      const label = 'require("string_pkg")';
      const dyn = require(pkgName);
      const a = require("undici");
      const b = require('resend');
      const c = require("undici");
    `;
    expect(extractLiteralRequirePackages(code)).toEqual(['undici', 'resend']);
    expect(extractLiteralRequirePackages('return 1 + 2;')).toEqual([]);
  });

  it('uses prelude + referencedPackages when executor.supportsPrelude is true and falls back when absent', async () => {
    const helpers = [
      {
        name: 'fetch_it',
        isEnabled: true,
        code: 'const u = require("undici"); return typeof u;',
      },
    ];
    const runSpy = vi.fn().mockResolvedValue('ok');
    const runBatchSpy = vi
      .fn()
      .mockResolvedValue({ value: 'batch-ok', shortCircuit: false });

    const preludeSvc = new RuntimeScriptExecutorService({
      kernelExecutorEngineService: {
        supportsPrelude: true,
        run: runSpy,
        runBatch: runBatchSpy,
      } as any,
      runtimeRegistryService: {
        getSharedHelpers: () => helpers,
      } as any,
    });

    await preludeSvc.run(
      'const p = require("resend"); return p;',
      { $share: {}, $api: { request: {} } },
      4000,
    );
    expect(runSpy).toHaveBeenCalledTimes(1);
    const [runCode, , runTimeout, runOpts] = runSpy.mock.calls[0]!;
    expect(runTimeout).toBe(4000);
    expect(runCode).not.toContain('async function helper_fetch_it');
    expect(runOpts.referencedPackages).toEqual(['resend']);
    expect(runOpts.prelude).toEqual({
      hash: createHash('sha256')
        .update(runOpts.prelude.code, 'utf16le')
        .digest('hex'),
      code: runOpts.prelude.code,
      referencedPackages: ['undici'],
    });
    expect(runOpts.prelude.code.startsWith("'use strict';\n")).toBe(true);

    const req = {
      routeData: {
        context: { $share: {}, $api: { request: {} } },
        __codeBlocks: [
          { type: 'preHook', code: 'const x = 1;' },
          { type: 'handler', code: 'const r = require("zod"); return r;' },
        ],
      },
    };
    await preludeSvc.runBatch(req, 5000);
    expect(runBatchSpy).toHaveBeenCalledTimes(1);
    const [batchReq, batchTimeout, batchOpts] = runBatchSpy.mock.calls[0]!;
    expect(batchTimeout).toBe(5000);
    expect(batchReq.routeData.__codeBlocks[0].referencedPackages).toEqual([]);
    expect(batchReq.routeData.__codeBlocks[1].referencedPackages).toEqual(['zod']);
    expect(batchReq.routeData.__codeBlocks[1].code).not.toContain(
      'async function helper_fetch_it',
    );
    expect(batchOpts.prelude).toEqual(runOpts.prelude);

    const legacyRunSpy = vi.fn().mockResolvedValue('legacy-ok');
    const legacyRunBatchSpy = vi
      .fn()
      .mockResolvedValue({ value: 'legacy-batch', shortCircuit: false });
    const legacySvc = new RuntimeScriptExecutorService({
      kernelExecutorEngineService: {
        run: legacyRunSpy,
        runBatch: legacyRunBatchSpy,
      } as any,
      runtimeRegistryService: {
        getSharedHelpers: () => helpers,
      } as any,
    });

    await legacySvc.run('return 1;', { $share: {}, $api: { request: {} } }, 3000);
    const [legacyCode, , , legacyOpts] = legacyRunSpy.mock.calls[0]!;
    expect(legacyCode).toContain('async function helper_fetch_it');
    expect(legacyOpts.prelude).toBeUndefined();
    expect(legacyOpts.referencedPackages).toBeUndefined();

    await legacySvc.runBatch({
      routeData: {
        context: { $share: {}, $api: { request: {} } },
        __codeBlocks: [
          { type: 'preHook', code: 'const a = 1;' },
          { type: 'handler', code: 'return a;' },
        ],
      },
    });
    const [legacyBatchReq, , legacyBatchOpts] = legacyRunBatchSpy.mock.calls[0]!;
    expect(legacyBatchReq.routeData.__codeBlocks[0].code).toContain(
      'async function helper_fetch_it',
    );
    expect(legacyBatchReq.routeData.__codeBlocks[1].code).not.toContain(
      'async function helper_fetch_it',
    );
    expect(legacyBatchOpts).toEqual({});
  });

  it('omits referencedPackages when scripts or helpers access $pkgs, @PKGS, or unicode escapes while keeping [] for literal newlines', async () => {
    const pkgRunSpy = vi.fn().mockResolvedValue('ok');
    const pkgRunBatchSpy = vi
      .fn()
      .mockResolvedValue({ value: 'batch-ok', shortCircuit: false });
    const svc = new RuntimeScriptExecutorService({
      kernelExecutorEngineService: {
        supportsPrelude: true,
        run: pkgRunSpy,
        runBatch: pkgRunBatchSpy,
      } as any,
      runtimeRegistryService: {
        getSharedHelpers: () => [
          {
            name: 'proxy_helper',
            isEnabled: true,
            code: 'return await $ctx.$pkgs.undici.request("https://example.invalid");',
          },
        ],
      } as any,
    });

    await svc.run('return await $ctx.$pkgs.fixture.echo(1);', {
      $share: {},
      $api: { request: {} },
    });
    const [, , , pkgsOpts] = pkgRunSpy.mock.calls[0]!;
    expect(pkgsOpts.referencedPackages).toBeUndefined();
    expect(pkgsOpts.prelude.referencedPackages).toBeUndefined();

    await svc.run("return 'line1\\nline2';", {
      $share: {},
      $api: { request: {} },
    });
    const [, , , newlineOpts] = pkgRunSpy.mock.calls[1]!;
    expect(newlineOpts.referencedPackages).toEqual([]);

    await svc.runBatch({
      routeData: {
        context: { $share: {}, $api: { request: {} } },
        __codeBlocks: [
          { type: 'preHook', code: "return 'a\\nb';" },
          { type: 'handler', code: 'return @PKGS.undici;' },
          { type: 'postHook', code: 'const x = "\\u0070kgs"; return x;' },
        ],
      },
    });
    const [batchReq, , batchOpts] = pkgRunBatchSpy.mock.calls[0]!;
    expect(batchOpts.prelude.referencedPackages).toBeUndefined();
    expect(batchReq.routeData.__codeBlocks[0].referencedPackages).toEqual([]);
    expect(batchReq.routeData.__codeBlocks[1].referencedPackages).toBeUndefined();
    expect(batchReq.routeData.__codeBlocks[2].referencedPackages).toBeUndefined();
  });
});
