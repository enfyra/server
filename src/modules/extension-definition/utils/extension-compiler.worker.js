'use strict';

const { randomUUID } = require('crypto');
const {
  readFileSync,
  writeFileSync,
  mkdirSync,
  existsSync,
  rmSync,
  readdirSync,
} = require('fs');
const { join, resolve, dirname } = require('path');

let activeTempDir = null;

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
      if (token && /^[a-zA-Z!@\-_]/.test(token) && token.length < 100) {
        candidates.add(token);
      }
    }
  }
  return Array.from(candidates);
}

async function generateTailwindCss(vueContent, projectRoot) {
  const candidates = extractCandidates(vueContent);
  if (candidates.length === 0) return '';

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

  const compiler = await compile(cssInput, {
    base: twBase,
    loadStylesheet,
    loadModule,
  });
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

async function buildExtension(vueContent, extensionId, projectRoot) {
  const safeExtensionId = sanitizeExtensionBuildName(extensionId);
  const buildId = `${safeExtensionId}-${Date.now()}-${randomUUID()}`;
  const tempDir = join(projectRoot, '.temp-extension-builds', buildId);
  const tempExtensionFile = join(tempDir, 'extension.vue');
  const tempEntryFile = join(tempDir, 'entry.js');
  activeTempDir = tempDir;

  try {
    if (!existsSync(tempDir)) {
      mkdirSync(tempDir, { recursive: true });
    }

    writeFileSync(tempExtensionFile, vueContent);
    writeFileSync(
      tempEntryFile,
      `
import ExtensionComponent from './extension.vue'
export default ExtensionComponent
`,
    );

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

    const [{ build }, vueModule] = await Promise.all([
      import('vite'),
      import('@vitejs/plugin-vue'),
    ]);
    const vue = vueModule.default || vueModule;

    await build({
      root: projectRoot,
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
          allow: [
            projectRoot,
            parentDir,
            resolve(projectRoot, 'node_modules'),
            resolve(parentDir, 'node_modules'),
            resolve(projectRoot, 'dist'),
          ],
        },
      },
      build: {
        lib: {
          entry: tempEntryFile,
          name: safeExtensionId,
          fileName: () => 'extension.js',
          formats: ['umd'],
        },
        outDir: join(tempDir, 'dist'),
        emptyOutDir: true,
        write: true,
        rollupOptions: {
          external: ['vue'],
          output: {
            globals: {
              vue: 'Vue',
            },
          },
        },
      },
      plugins: [vue()],
    });

    const compiledFile = join(tempDir, 'dist', 'extension.js');
    let compiledCode = readFileSync(compiledFile, 'utf-8');
    const cssParts = [];

    const distDir = join(tempDir, 'dist');
    const cssFiles = readdirSync(distDir).filter((f) => f.endsWith('.css'));
    for (const f of cssFiles) {
      const content = readFileSync(join(distDir, f), 'utf-8').trim();
      if (content) cssParts.push(content);
    }

    try {
      const twCss = await generateTailwindCss(vueContent, projectRoot);
      if (twCss) cssParts.push(twCss);
    } catch {}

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

function sendAndExit(payload, exitCode) {
  if (typeof process.send === 'function') {
    process.send(payload, () => process.exit(exitCode));
  } else {
    process.exit(exitCode);
  }
}

process.once('message', async (msg) => {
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
    sendAndExit({ ok: true, compiledCode }, 0);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    sendAndExit({ ok: false, message }, 1);
  }
});
