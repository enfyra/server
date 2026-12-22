import * as path from 'path';
import { createHash } from 'crypto';

export const NATIVE_CDN_STUB_SOURCE =
  'export function getCPUInfo() { return {}; }\nexport default { getCPUInfo };\n';
export const OPTIONAL_PEER_CDN_STUB_SOURCE =
  'export const __esModule = true;\nexport default null;\n';

const NATIVE_ADDON_BUILD_TOOLS = [
  'node-gyp',
  'node-pre-gyp',
  'prebuild-install',
  'cmake-js',
  'napi-build-utils',
  'node-gyp-build',
];

const NATIVE_ADDON_LOADER_DEPS = new Set([
  'node-gyp-build',
  '@mapbox/node-pre-gyp',
  'node-pre-gyp',
  'prebuild-install',
  'bindings',
  'node-addon-api',
  'nan',
]);

const NATIVE_ADDON_ALTERNATIVES: Record<string, string> = {
  bcrypt: 'Use @HELPERS.$bcrypt or pure-JS "bcryptjs".',
  argon2: 'Use @HELPERS.$bcrypt or pure-JS "bcryptjs".',
  sharp: 'Use built-in /assets/:id image transforms or pure-JS "jpeg-js" / "pngjs".',
  'better-sqlite3': 'Use Enfyra database tables or pure-JS clients such as "pg".',
  sqlite3: 'Use Enfyra database tables or pure-JS clients such as "pg".',
  canvas: 'Use pure-JS "pngjs" or SVG generation.',
};

export function detectNativeAddonManifest(
  packageName: string,
  manifest: Record<string, any> | null | undefined,
): string | null {
  if (!manifest || typeof manifest !== 'object') return null;

  let reason: string | null = null;
  if (manifest.gypfile === true) {
    reason = 'gypfile';
  } else if (manifest.binary && typeof manifest.binary === 'object') {
    reason = 'native binary manifest';
  } else {
    const scripts =
      manifest.scripts && typeof manifest.scripts === 'object'
        ? (manifest.scripts as Record<string, unknown>)
        : {};
    for (const key of ['install', 'preinstall', 'postinstall']) {
      const cmd = typeof scripts[key] === 'string' ? scripts[key] : '';
      const hit = NATIVE_ADDON_BUILD_TOOLS.find((tool) => cmd.includes(tool));
      if (hit) {
        reason = `${key} script (${hit})`;
        break;
      }
    }
    if (!reason && manifest.dependencies && typeof manifest.dependencies === 'object') {
      const depHit = Object.keys(manifest.dependencies).find((dep) =>
        NATIVE_ADDON_LOADER_DEPS.has(dep),
      );
      if (depHit) {
        reason = `native loader dependency (${depHit})`;
      }
    }
  }

  if (!reason) return null;
  const hint = NATIVE_ADDON_ALTERNATIVES[packageName];
  return `Package "${packageName}" requires a native C++ Node-API addon (${reason}), which is not supported by Enfyra's CDN package runtime.${hint ? ` ${hint}` : ' Choose a pure-JavaScript alternative.'}`;
}

export type CdnDependencyHints = Map<string, string>;

type ParsedCdnPackageSpecifier = {
  name: string;
  version: string | null;
  packagePath: string;
  query: string;
};

export function getCdnDependencyFilePath(
  specifier: string,
  packageDir: string,
  depsDir: string,
): string {
  const withoutQuery = specifier.split('?')[0] || specifier;
  const basename = path.basename(withoutQuery) || 'index';
  const safeBase = basename.replace(/[^a-zA-Z0-9._-]/g, '_');
  const hash = createHash('sha1')
    .update(specifier)
    .digest('hex')
    .slice(0, 12);
  return path.join(packageDir, depsDir, `cdn-${hash}-${safeBase}.mjs`);
}

export function resolveCdnImportSpecifier(
  specifier: string,
  sourceSpecifier: string,
): string {
  if (!specifier.startsWith('./') && !specifier.startsWith('../')) {
    return specifier;
  }
  if (sourceSpecifier.startsWith('file://')) {
    const sourceUrl = new URL(sourceSpecifier);
    const resolved = new URL(specifier, sourceUrl);
    return resolved.href;
  }
  const [sourcePath, sourceQuery] = sourceSpecifier.split('?');
  const resolvedPath = path.posix.normalize(
    path.posix.join(path.posix.dirname(sourcePath || '/'), specifier),
  );
  return sourceQuery ? `${resolvedPath}?${sourceQuery}` : resolvedPath;
}

export function isNativeCdnImport(specifier: string): boolean {
  const [packagePath = ''] = specifier.split('?');
  return packagePath.endsWith('.node');
}

export function parseCdnPackageSpecifier(
  specifier: string,
): ParsedCdnPackageSpecifier | null {
  if (!specifier.startsWith('/')) return null;
  const [packagePath = '', query = ''] = specifier.split('?');
  const [firstPart, secondPart] = packagePath.split('/').filter(Boolean);
  if (!firstPart) return null;

  let name: string;
  let version: string | null = null;
  if (firstPart.startsWith('@')) {
    if (!secondPart) return null;
    const versionIndex = secondPart.lastIndexOf('@');
    name =
      versionIndex > 0
        ? `${firstPart}/${secondPart.slice(0, versionIndex)}`
        : `${firstPart}/${secondPart}`;
    version = versionIndex > 0 ? secondPart.slice(versionIndex + 1) : null;
  } else {
    const versionIndex = firstPart.lastIndexOf('@');
    name = versionIndex > 0 ? firstPart.slice(0, versionIndex) : firstPart;
    version = versionIndex > 0 ? firstPart.slice(versionIndex + 1) : null;
  }

  return { name, version, packagePath, query };
}

export function applyDependencyHintToCdnSpecifier(
  specifier: string,
  dependencyHints: CdnDependencyHints,
): string {
  const parsed = parseCdnPackageSpecifier(specifier);
  if (!parsed || parsed.version) return specifier;

  const hintedVersion = dependencyHints.get(parsed.name);
  if (!hintedVersion) return specifier;

  const prefix = parsed.name.startsWith('@')
    ? `/${parsed.name}@${hintedVersion}`
    : `/${parsed.name}@${hintedVersion}`;
  const nameParts = parsed.name.split('/');
  const pathParts = parsed.packagePath.split('/').filter(Boolean);
  const rest = pathParts.slice(nameParts.length).join('/');
  const hintedPath = rest ? `${prefix}/${rest}` : prefix;
  return parsed.query ? `${hintedPath}?${parsed.query}` : hintedPath;
}

export function toRelativeImport(depPath: string, currentDir: string): string {
  const relative = path.relative(currentDir, depPath);
  return relative.startsWith('.') ? relative : `./${relative}`;
}

export function suppressMissingModuleConsoleErrors(code: string): string {
  return code.replace(
    /default:console\.error\('module "'\+n\+'" not found'\);return null;/g,
    'default:return null;',
  );
}

export function injectNodeEsmGlobals(code: string): string {
  if (!code.includes('__dirname') && !code.includes('__filename')) {
    return code;
  }
  return [
    'import { fileURLToPath as __enfyraFileURLToPath } from "node:url";',
    'import { dirname as __enfyraDirname } from "node:path";',
    'const __filename = __enfyraFileURLToPath(import.meta.url);',
    'const __dirname = __enfyraDirname(__filename);',
    code,
  ].join('\n');
}
