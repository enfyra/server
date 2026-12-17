import { ExecutorEngineService as KernelExecutorEngineService } from '@enfyra/kernel';
import {
  compileScriptSource,
  extractLiteralRequirePackages,
} from '../../../shared/utils/script-code.util';
import {
  assertComposedScriptSize,
  buildSharedHelperPrelude,
  buildSharedHelperRuntime,
  wrapWithSharedHelpers,
} from '../../../shared/utils/shared-helper-runtime.util';
import { createHash, randomUUID } from 'node:crypto';
import { logStore } from '../../../shared/log-store';
import type { RuntimeRegistryService } from './runtime-registry.service';
import type { SharedHelperDefinition } from '../../../shared/types/shared-helper.types';

import type { DynamicCodeBlock as CodeBlock, ScriptRepairCallback as RepairCallback } from '../../../shared/types/dynamic-script-execution.types';

type RunOptions = {
  sourceKind?: string;
  scriptId?: string | number;
  sourceCode?: string | null;
  scriptLanguage?: string | null;
  onCompiledCodeRepair?: RepairCallback;
};

type HelperRuntimePrelude = {
  hash: string;
  code: string;
  referencedPackages?: readonly string[];
};

type RunBatchOptions = {
  signal?: AbortSignal;
  prelude?: HelperRuntimePrelude;
};

const EMPTY_REFERENCED_PACKAGES: readonly string[] = Object.freeze([]);
const BLOCK_PACKAGE_CACHE_MAX = 1024;
const UNICODE_ESCAPE_RE = /\\u(?:[0-9a-fA-F]{4}|\{)/;

export class RuntimeScriptExecutorService {
  private readonly resolveKernelExecutorEngine: () => KernelExecutorEngineService;
  private cachedKernelExecutorEngine?: KernelExecutorEngineService;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private runtimeDefinitions?: readonly SharedHelperDefinition[];
  private compiledHelperRuntime: string | undefined;
  private compiledHelperPrelude: HelperRuntimePrelude | undefined;
  private readonly blockPackageCache = new Map<
    string,
    readonly string[] | undefined
  >();
  private readonly preparedBlockCache = new Map<
    string,
    {
      code: string;
      codeHash: string;
      referencedPackages: readonly string[] | undefined;
    }
  >();

  constructor(deps: {
    kernelExecutorEngineService: KernelExecutorEngineService;
    runtimeRegistryService: RuntimeRegistryService;
  }) {
    this.resolveKernelExecutorEngine = () => {
      if (!this.cachedKernelExecutorEngine) {
        this.cachedKernelExecutorEngine = deps.kernelExecutorEngineService;
      }
      return this.cachedKernelExecutorEngine;
    };
    this.runtimeRegistryService = deps.runtimeRegistryService;
  }

  register(req: any, block: CodeBlock): void {
    if (!req.routeData.__codeBlocks) req.routeData.__codeBlocks = [];
    req.routeData.__codeBlocks.push(block);
  }

  private getHelperState(): {
    runtime: string | undefined;
    prelude: HelperRuntimePrelude | undefined;
  } {
    const definitions = this.runtimeRegistryService.getSharedHelpers();
    if (definitions !== this.runtimeDefinitions) {
      this.preparedBlockCache.clear();
      const runtime = definitions.length
        ? buildSharedHelperRuntime(definitions)
        : undefined;
      this.runtimeDefinitions = definitions;
      this.compiledHelperRuntime = runtime;
      if (runtime) {
        const preludeCode = buildSharedHelperPrelude(runtime);
        const hash = createHash('sha256')
          .update(preludeCode, 'utf16le')
          .digest('hex');
        const referencedPackages =
          this.extractHelperDefinitionsReferencedPackages(definitions);
        this.compiledHelperPrelude = {
          hash,
          code: preludeCode,
          ...(referencedPackages !== undefined ? { referencedPackages } : {}),
        };
      } else {
        this.compiledHelperPrelude = undefined;
      }
    }
    return {
      runtime: this.compiledHelperRuntime,
      prelude: this.compiledHelperPrelude,
    };
  }

  private extractHelperDefinitionsReferencedPackages(
    definitions: readonly SharedHelperDefinition[],
  ): readonly string[] | undefined {
    const names = new Set<string>();
    for (const helper of definitions) {
      if (!helper.isEnabled || !helper.code) continue;
      const refs = this.extractReferencedPackages(helper.code);
      if (refs === undefined) return undefined;
      for (const name of refs) names.add(name);
    }
    return [...names];
  }

  private extractReferencedPackages(
    code: string,
  ): readonly string[] | undefined {
    if (!code) return EMPTY_REFERENCED_PACKAGES;
    if (
      code.includes('$pkgs') ||
      code.includes('@PKGS') ||
      UNICODE_ESCAPE_RE.test(code)
    ) {
      return undefined;
    }
    if (!code.includes('require')) {
      return EMPTY_REFERENCED_PACKAGES;
    }
    return extractLiteralRequirePackages(code);
  }

  private getReferencedPackages(
    code: string,
  ): readonly string[] | undefined {
    if (!code) return EMPTY_REFERENCED_PACKAGES;
    if (
      !code.includes('$pkgs') &&
      !code.includes('@PKGS') &&
      !code.includes('require') &&
      !UNICODE_ESCAPE_RE.test(code)
    ) {
      return EMPTY_REFERENCED_PACKAGES;
    }
    const cacheKey = createHash('sha256').update(code, 'utf16le').digest('hex');
    if (this.blockPackageCache.has(cacheKey)) {
      const cached = this.blockPackageCache.get(cacheKey);
      this.blockPackageCache.delete(cacheKey);
      this.blockPackageCache.set(cacheKey, cached);
      return cached;
    }
    const extracted = this.extractReferencedPackages(code);
    this.blockPackageCache.set(cacheKey, extracted);
    while (this.blockPackageCache.size > BLOCK_PACKAGE_CACHE_MAX) {
      const oldest = this.blockPackageCache.keys().next().value;
      if (oldest === undefined) break;
      this.blockPackageCache.delete(oldest);
    }
    return extracted;
  }

  private prepareCachedBlock(
    rawCode: string,
    runtime: string | undefined,
  ): {
    code: string;
    codeHash: string;
    referencedPackages: readonly string[] | undefined;
  } {
    const cached = this.preparedBlockCache.get(rawCode);
    if (cached !== undefined) {
      this.preparedBlockCache.delete(rawCode);
      this.preparedBlockCache.set(rawCode, cached);
      return cached;
    }
    let wrappedCode = rawCode;
    if (runtime) {
      assertComposedScriptSize(rawCode, runtime);
      wrappedCode = wrapWithSharedHelpers(rawCode, runtime, false);
    }
    const codeHash = createHash('sha256')
      .update(wrappedCode, 'utf16le')
      .digest('hex');
    const referencedPackages = this.extractReferencedPackages(wrappedCode);
    const entry = { code: wrappedCode, codeHash, referencedPackages };
    this.preparedBlockCache.set(rawCode, entry);
    while (this.preparedBlockCache.size > BLOCK_PACKAGE_CACHE_MAX) {
      const oldest = this.preparedBlockCache.keys().next().value;
      if (oldest === undefined) break;
      this.preparedBlockCache.delete(oldest);
    }
    return entry;
  }

  private supportsKernelPrelude(
    executor: KernelExecutorEngineService,
  ): boolean {
    return (executor as { supportsPrelude?: boolean }).supportsPrelude === true;
  }

  async run(
    code: string,
    ctx: any,
    timeoutMs?: number | null,
    options: RunOptions = {},
  ): Promise<any> {
    ctx.$api ??= {};
    ctx.$api.request ??= {};
    ctx.$api.request.correlationId ??=
      logStore.getStore()?.correlationId ??
      ctx.$flow?.$meta?.executionId ??
      randomUUID();
    const sourceCode = options.sourceCode ?? code;
    const { runtime, prelude } = this.getHelperState();
    const executor = this.resolveKernelExecutorEngine();
    const withPreludeSupport = this.supportsKernelPrelude(executor);
    const usePrelude = Boolean(prelude && withPreludeSupport);
    const prepareExecutable = (value: string) => {
      if (withPreludeSupport && (usePrelude || !runtime)) {
        const prepared = this.prepareCachedBlock(value, runtime);
        return {
          code: prepared.code,
          options: {
            sourceCode,
            codeHash: prepared.codeHash,
            scriptLanguage: options.scriptLanguage,
            scriptId: options.scriptId,
            sourceKind: options.sourceKind ?? (ctx.$flow ? 'flow' : 'run'),
            ...(prepared.referencedPackages !== undefined
              ? { referencedPackages: prepared.referencedPackages }
              : {}),
            ...(usePrelude && prelude ? { prelude } : {}),
          },
        };
      }
      const wrapped = runtime ? wrapWithSharedHelpers(value, runtime, true) : value;
      const wrappedRefs = withPreludeSupport
        ? this.getReferencedPackages(wrapped)
        : undefined;
      return {
        code: wrapped,
        options: {
          sourceCode,
          scriptLanguage: options.scriptLanguage,
          scriptId: options.scriptId,
          sourceKind: options.sourceKind ?? (ctx.$flow ? 'flow' : 'run'),
          ...(wrappedRefs !== undefined
            ? { referencedPackages: wrappedRefs }
            : {}),
        },
      };
    };
    const initial = prepareExecutable(code);
    try {
      return await executor.run(
        initial.code,
        ctx,
        timeoutMs ?? undefined,
        initial.options as Parameters<KernelExecutorEngineService['run']>[3],
      );
    } catch (error) {
      if (!this.isStaleCompiledCodeFailure(error)) throw error;
      const fallbackCode = compileScriptSource(
        sourceCode,
        options.scriptLanguage ?? 'typescript',
      );
      if (!fallbackCode || fallbackCode === code) throw error;
      this.scheduleCompiledCodeRepair(
        options.onCompiledCodeRepair,
        fallbackCode,
      );
      const fallback = prepareExecutable(fallbackCode);
      return await executor.run(
        fallback.code,
        ctx,
        timeoutMs ?? undefined,
        fallback.options as Parameters<KernelExecutorEngineService['run']>[3],
      );
    }
  }

  async runBatch(
    req: any,
    timeoutMs?: number | null,
    options: RunBatchOptions = {},
  ): Promise<{ value: any; shortCircuit: boolean }> {
    const ctx = req.routeData.context;
    ctx.$api ??= {};
    ctx.$api.request ??= {};
    ctx.$api.request.correlationId ??=
      req.correlationId ?? logStore.getStore()?.correlationId ?? randomUUID();
    const { runtime, prelude } = this.getHelperState();
    const executor = this.resolveKernelExecutorEngine();
    const withPreludeSupport = this.supportsKernelPrelude(executor);
    const usePrelude = Boolean(prelude && withPreludeSupport);
    const executableRequest = (blocks: CodeBlock[]) => {
      if (!runtime && !withPreludeSupport) {
        return {
          ...req,
          routeData: { ...req.routeData, __codeBlocks: blocks },
        };
      }
      const first = Math.max(
        0,
        blocks.findIndex((block) => block.type !== 'postHook'),
      );
      return {
        ...req,
        routeData: {
          ...req.routeData,
          __codeBlocks: blocks.map((block, index) => {
            if (withPreludeSupport && (usePrelude || !runtime)) {
              const prepared = this.prepareCachedBlock(block.code, runtime);
              return {
                ...block,
                code: prepared.code,
                codeHash: prepared.codeHash,
                ...(prepared.referencedPackages !== undefined
                  ? { referencedPackages: prepared.referencedPackages }
                  : {}),
              };
            }
            const blockCode = runtime
              ? wrapWithSharedHelpers(block.code, runtime, index === first)
              : block.code;
            const blockRefs = withPreludeSupport
              ? this.getReferencedPackages(blockCode)
              : undefined;
            return {
              ...block,
              code: blockCode,
              ...(blockRefs !== undefined
                ? { referencedPackages: blockRefs }
                : {}),
            };
          }),
        },
      };
    };
    const batchOptions = (
      usePrelude && prelude ? { ...(options ?? {}), prelude } : options
    ) as Parameters<KernelExecutorEngineService['runBatch']>[2];
    const blocks: CodeBlock[] = req.routeData.__codeBlocks || [];
    try {
      return await executor.runBatch(
        executableRequest(blocks),
        timeoutMs ?? undefined,
        batchOptions,
      );
    } catch (error) {
      if (!this.isStaleCompiledCodeFailure(error)) throw error;
      const fallbackBlocks = blocks.map((block) => {
        const sourceCode = block.sourceCode ?? block.code;
        return {
          ...block,
          code:
            compileScriptSource(
              sourceCode,
              block.scriptLanguage ?? 'typescript',
            ) ?? '',
          sourceCode,
        };
      });
      if (
        !fallbackBlocks.some(
          (block, index) => block.code !== blocks[index]?.code,
        )
      )
        throw error;
      for (const [index, block] of blocks.entries()) {
        const fallbackCode = fallbackBlocks[index]?.code;
        if (fallbackCode && fallbackCode !== block.code)
          this.scheduleCompiledCodeRepair(
            block.onCompiledCodeRepair,
            fallbackCode,
          );
      }
      return await executor.runBatch(
        executableRequest(fallbackBlocks),
        timeoutMs ?? undefined,
        batchOptions,
      );
    }
  }

  private isStaleCompiledCodeFailure(error: unknown): boolean {
    if (!error || typeof error !== 'object' || !('details' in error))
      return false;
    const details = error.details;
    if (!details || typeof details !== 'object') return false;
    const executionDetails = details as Record<string, unknown>;
    return (
      executionDetails.errorName === 'SyntaxError' &&
      executionDetails.executionStage === 'compile'
    );
  }

  private scheduleCompiledCodeRepair(
    handler: RepairCallback | undefined,
    compiledCode: string,
  ) {
    if (!handler) return;
    Promise.resolve(handler(compiledCode)).catch(() => {});
  }
}
