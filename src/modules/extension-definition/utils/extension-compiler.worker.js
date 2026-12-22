'use strict';

const { randomUUID } = require('crypto');
const {
  readFileSync,
  writeFileSync,
  mkdirSync,
  existsSync,
  rmSync,
} = require('fs');
const { join, resolve, dirname, relative, isAbsolute } = require('path');

let activeTempDir = null;
let cachedVite = null;
let cachedVuePlugin = null;
const cachedVuePaths = new Map();
const cachedTailwindCompilers = new Map();

function cleanupTempDir(dir) {
  if (!dir) return;
  try {
    if (existsSync(dir)) {
      rmSync(dir, { recursive: true, force: true });
    }
  } catch {}
}

function handleTerminationSignal() {
  cleanupTempDir(activeTempDir);
  activeTempDir = null;
  process.exit(1);
}

process.on('SIGTERM', handleTerminationSignal);
process.on('SIGINT', handleTerminationSignal);

function sanitizeExtensionBuildName(extensionId) {
  const normalized =
    typeof extensionId === 'string' ? extensionId.trim() : 'extension';
  const safeName = normalized.replace(/[^A-Za-z0-9_-]/g, '_').slice(0, 80);
  return safeName || 'extension';
}

function extractCandidates(source) {
  const candidates = new Set();
  const regex = /["'`]([^"'`]*)["'`]/g;
  let match;
  while ((match = regex.exec(source)) !== null) {
    const candidate = match[1];
    if (candidate === undefined) continue;
    for (const token of candidate.split(/\s+/)) {
      if (token && /^[a-zA-Z!@\-_\[]/.test(token) && token.length < 100) {
        candidates.add(token);
      }
    }
  }
  return Array.from(candidates);
}

async function getTailwindCompiler(projectRoot) {
  const cached = cachedTailwindCompilers.get(projectRoot);
  if (cached) return cached;

  const promise = (async () => {
    const { compile } = await import('tailwindcss');
    const twBase = dirname(
      require.resolve('tailwindcss/package.json', { paths: [projectRoot, __dirname] }),
    );

    const themeConfigPath = resolve(
      projectRoot,
      '..',
      'app',
      'tailwind.theme.js',
    );
    const configDirective = existsSync(themeConfigPath)
      ? `@config "${themeConfigPath}";\n`
      : '';

    const cssInput = [
      configDirective,
      '@import "tailwindcss/theme.css";',
      '@import "tailwindcss/utilities.css";',
      '@variant dark (&:where(.dark, .dark *));',
    ].join('\n');

    const loadStylesheet = async (id, base) => {
      let resolved;
      try {
        resolved = require.resolve(id, { paths: [base, projectRoot] });
      } catch {
        resolved = resolve(base, id);
      }
      return {
        content: readFileSync(resolved, 'utf-8'),
        base: dirname(resolved),
      };
    };

    const loadModule = async (id, base) => {
      const resolved = require.resolve(id, { paths: [base, projectRoot] });
      const mod = await import(resolved);
      return { module: mod.default || mod, base: dirname(resolved) };
    };

    return compile(cssInput, {
      base: twBase,
      loadStylesheet,
      loadModule,
    });
  })().catch((err) => {
    cachedTailwindCompilers.delete(projectRoot);
    throw err;
  });

  cachedTailwindCompilers.set(projectRoot, promise);
  return promise;
}

async function generateTailwindCss(vueContent, projectRoot) {
  const candidates = extractCandidates(vueContent);
  if (candidates.length === 0) return '';

  const compiler = await getTailwindCompiler(projectRoot);
  let css = compiler.build(candidates);

  css = css.replace(/\/\*!.*?\*\//g, '');
  css = css.replace(/@property\s+--[\w-]+\s*\{[^}]*\}/g, '');
  css = css.replace(/@layer\s+properties\s*\{[\s\S]*?\}\s*\}\s*\}/g, '');
  css = css.replace(/@layer\s+[\w-]+\s*;/g, '');
  let rootBlock = '';
  css = css.replace(/:root,?\s*:host\s*\{[^}]*\}/g, (match) => {
    rootBlock = match;
    return '';
  });

  css = css.trim();
  if (!css && !rootBlock) return '';

  const parts = [];
  if (rootBlock) parts.push(rootBlock);
  if (css) parts.push(`@layer utilities {\n${css}\n}`);

  return parts.join('\n');
}

function resolveVuePaths(projectRoot) {
  const cached = cachedVuePaths.get(projectRoot);
  if (cached) return cached;

  const parentDir = resolve(projectRoot, '..');
  const possibleVuePaths = [
    resolve(parentDir, 'node_modules/vue'),
    resolve(projectRoot, 'node_modules/vue'),
    resolve(projectRoot, 'dist/node_modules/vue'),
  ];
  const possibleCompilerPaths = [
    resolve(parentDir, 'node_modules/@vue/compiler-sfc'),
    resolve(projectRoot, 'node_modules/@vue/compiler-sfc'),
    resolve(projectRoot, 'dist/node_modules/@vue/compiler-sfc'),
  ];

  let vuePath;
  let vueCompilerPath;

  try {
    vuePath = require.resolve('vue', { paths: [projectRoot, __dirname] });
    try {
      vueCompilerPath = require.resolve('vue/compiler-sfc', {
        paths: [projectRoot, __dirname],
      });
    } catch {
      vueCompilerPath = require.resolve('@vue/compiler-sfc', {
        paths: [projectRoot, __dirname],
      });
    }
  } catch {
    vuePath = possibleVuePaths.find((p) => existsSync(p));
    vueCompilerPath = possibleCompilerPaths.find((p) => existsSync(p));
  }

  if (!vuePath || !existsSync(vuePath)) {
    throw new Error(
      `Vue not found. Make sure vue is installed. Searched: ${possibleVuePaths.join(', ')}`,
    );
  }
  if (!vueCompilerPath || !existsSync(vueCompilerPath)) {
    throw new Error(
      `Vue compiler-sfc not found. Make sure vue is installed. Searched: ${possibleCompilerPaths.join(', ')}`,
    );
  }

  const resolved = { parentDir, vuePath, vueCompilerPath };
  cachedVuePaths.set(projectRoot, resolved);
  return resolved;
}

async function getViteAndVue() {
  if (!cachedVite || !cachedVuePlugin) {
    const [{ build }, vueModule] = await Promise.all([
      import('vite'),
      import('@vitejs/plugin-vue'),
    ]);
    cachedVite = build;
    cachedVuePlugin = vueModule.default || vueModule;
  }
  return { build: cachedVite, vue: cachedVuePlugin };
}

function collectRollupOutputs(buildResult) {
  const outputs = Array.isArray(buildResult) ? buildResult : [buildResult];
  let compiledCode = '';
  const cssParts = [];

  for (const entry of outputs) {
    if (!entry || !Array.isArray(entry.output)) continue;
    for (const item of entry.output) {
      if (item.type === 'chunk' && !compiledCode) {
        compiledCode = item.code;
      } else if (
        item.type === 'asset' &&
        typeof item.fileName === 'string' &&
        item.fileName.endsWith('.css')
      ) {
        const raw =
          typeof item.source === 'string'
            ? item.source
            : Buffer.from(item.source).toString('utf-8');
        const trimmed = raw.trim();
        if (trimmed) cssParts.push(trimmed);
      }
    }
  }

  return { compiledCode, cssParts };
}

function createExtensionSandboxPlugin(tempDir, vuePath, vueCompilerPath) {
  const normalizedTempDir = resolve(tempDir);
  const allowedStaticIds = new Set(
    [vuePath, vueCompilerPath].filter(Boolean).map((p) => resolve(p)),
  );
  const allowedBareSpecifiers = new Set([
    'vue',
    'vue/compiler-sfc',
    '@vue/compiler-sfc',
  ]);
  const stripQueryAndHash = (id) => id.split(/[?#]/, 1)[0];
  const isInsideTempDir = (candidatePath) => {
    const resolved = resolve(candidatePath);
    const rel = relative(normalizedTempDir, resolved);
    return rel === '' || (!rel.startsWith('..') && !isAbsolute(rel));
  };
  const hasDangerousQuery = (id) => {
    const queryIdx = id.indexOf('?');
    if (queryIdx === -1) return false;
    const query = id.slice(queryIdx + 1);
    return /(?:^|&)(?:raw|url|inline|worker|sharedworker)(?:=|&|$)/i.test(query);
  };

  return {
    name: 'enfyra-extension-sandbox',
    enforce: 'pre',
    resolveId(source, importer) {
      if (
        !source ||
        source.startsWith('\0') ||
        source.startsWith('plugin-vue:') ||
        allowedBareSpecifiers.has(source)
      ) {
        return null;
      }

      if (source.startsWith('/@fs/') || source.startsWith('file://')) {
        throw new Error(`Import outside extension sandbox is not allowed: ${source}`);
      }

      const cleanSource = stripQueryAndHash(source);
      const cleanImporter = importer ? stripQueryAndHash(importer) : '';
      const isRelativeOrAbsolute =
        cleanSource.startsWith('.') ||
        cleanSource.startsWith('/') ||
        /^[a-zA-Z]:[\\/]/.test(cleanSource);

      if (isRelativeOrAbsolute) {
        const baseDir =
          cleanImporter && !cleanImporter.startsWith('\0')
            ? dirname(cleanImporter)
            : normalizedTempDir;
        const candidate = isAbsolute(cleanSource)
          ? resolve(cleanSource)
          : resolve(baseDir, cleanSource);

        if (allowedStaticIds.has(candidate) && !hasDangerousQuery(source)) {
          return null;
        }
        if (!isInsideTempDir(candidate)) {
          throw new Error(`Import outside extension sandbox is not allowed: ${source}`);
        }
        if (hasDangerousQuery(source)) {
          throw new Error(`Query import modifier is not allowed in extension sandbox: ${source}`);
        }
        return null;
      }

      if (hasDangerousQuery(source)) {
        throw new Error(`Query import modifier is not allowed in extension sandbox: ${source}`);
      }
      throw new Error(`External import "${source}" is not allowed in extension source`);
    },
    load(id) {
      if (!id || id.startsWith('\0') || id.startsWith('plugin-vue:')) {
        return null;
      }
      const cleanId = stripQueryAndHash(id);
      const resolvedId = resolve(cleanId);
      if (isInsideTempDir(resolvedId) || allowedStaticIds.has(resolvedId)) {
        return null;
      }
      throw new Error(`File access outside extension sandbox is not allowed: ${cleanId}`);
    },
  };
}

async function buildExtension(vueContent, extensionId, projectRoot) {
  const safeExtensionId = sanitizeExtensionBuildName(extensionId);
  const buildId = `${safeExtensionId}-${Date.now()}-${randomUUID()}`;
  const tempDir = join(projectRoot, '.temp-extension-builds', buildId);
  const tempExtensionFile = join(tempDir, 'extension.vue');
  const tempEntryFile = join(tempDir, 'entry.js');
  activeTempDir = tempDir;

  try {
    mkdirSync(tempDir, { recursive: true });
    writeFileSync(tempExtensionFile, vueContent);
    writeFileSync(
      tempEntryFile,
      `
import ExtensionComponent from './extension.vue'
export default ExtensionComponent
`,
    );

    const { parentDir, vuePath, vueCompilerPath } = resolveVuePaths(projectRoot);
    const { build, vue } = await getViteAndVue();

    const [buildResult, twCss] = await Promise.all([
      build({
        configFile: false,
        publicDir: false,
        root: tempDir,
        logLevel: 'silent',
        resolve: {
          alias: {
            vue: vuePath,
            'vue/compiler-sfc': vueCompilerPath,
            '@vue/compiler-sfc': vueCompilerPath,
          },
          dedupe: ['vue', '@vue/compiler-sfc'],
        },
        server: {
          fs: {
            strict: true,
            allow: [tempDir],
          },
        },
        build: {
          copyPublicDir: false,
          reportCompressedSize: false,
          write: false,
          lib: {
            entry: tempEntryFile,
            name: safeExtensionId,
            fileName: () => 'extension.js',
            formats: ['umd'],
          },
          outDir: join(tempDir, 'dist'),
          emptyOutDir: true,
          rollupOptions: {
            external: ['vue'],
            output: {
              globals: {
                vue: 'Vue',
              },
            },
          },
        },
        plugins: [
          createExtensionSandboxPlugin(tempDir, vuePath, vueCompilerPath),
          vue(),
        ],
      }),
      generateTailwindCss(vueContent, projectRoot).catch(() => ''),
    ]);

    let { compiledCode, cssParts } = collectRollupOutputs(buildResult);
    if (!compiledCode) {
      throw new Error('Vite build produced no JavaScript output');
    }
    if (twCss) cssParts.push(twCss);

    if (cssParts.length > 0) {
      const allCss = cssParts.join('\n');
      const extensionKey = JSON.stringify(safeExtensionId);
      compiledCode += `\nif(typeof window!=="undefined"&&window[${extensionKey}]){window[${extensionKey}].__extensionCss=${JSON.stringify(allCss)};}`;
    }

    return compiledCode;
  } finally {
    cleanupTempDir(tempDir);
    activeTempDir = null;
  }
}

function sendMessage(payload) {
  if (typeof process.send === 'function' && process.connected) {
    process.send(payload);
  }
}

let queue = Promise.resolve();

process.on('message', (msg) => {
  const jobId = msg && msg.jobId !== undefined ? msg.jobId : undefined;
  queue = queue.then(async () => {
    try {
      if (!msg || typeof msg.vueContent !== 'string') {
        throw new Error('Extension compiler worker requires vueContent');
      }
      const projectRoot =
        typeof msg.projectRoot === 'string' && msg.projectRoot
          ? msg.projectRoot
          : process.cwd();
      const compiledCode = await buildExtension(
        msg.vueContent,
        msg.extensionId,
        projectRoot,
      );
      sendMessage({ jobId, ok: true, compiledCode });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      sendMessage({ jobId, ok: false, message });
    }
  });
});
