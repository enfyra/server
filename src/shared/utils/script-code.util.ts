import type * as ts from 'typescript';
import { transformTemplateSyntax } from './template-syntax.util';
import { SCRIPT_TABLE_NAME_SET } from './script-table-contract.constants';
import { assertSharedHelperName } from './shared-helper-name.util';
import { withTypeScript } from './typescript-compiler.util';

const AsyncFunction = Object.getPrototypeOf(async function () {})
  .constructor as new (body: string) => unknown;

type ScriptLanguage = 'javascript' | 'typescript';

interface ScriptFields {
  scriptLanguage?: ScriptLanguage | string | null;
  sourceCode?: string | null;
  compiledCode?: string | null;
  [key: string]: any;
}

interface ExecutableScriptResult {
  code: string | null;
  compiledCode?: string | null;
  shouldPersistCompiledCode: boolean;
}

interface ScriptContractRepairResult extends ExecutableScriptResult {
  sourceCode: string | null;
  scriptLanguage: ScriptLanguage;
}

export function normalizeScriptLanguage(value: unknown): ScriptLanguage {
  return scriptContractService.normalizeLanguage(value);
}

class ScriptContractService {
  isScriptTable(tableName: string): boolean {
    return SCRIPT_TABLE_NAME_SET.has(tableName);
  }

  normalizeLanguage(value: unknown): ScriptLanguage {
    return value === 'javascript' ? 'javascript' : 'typescript';
  }

  compileSource(
    sourceCode: string | null | undefined,
    scriptLanguage: unknown,
  ): string | null {
    if (sourceCode == null || sourceCode === '') return null;

    const transformed = transformTemplateSyntax(String(sourceCode));
    const language = this.normalizeLanguage(scriptLanguage);
    const compiled =
      language === 'javascript'
        ? transformed
        : this.transpileTypeScript(transformed);

    this.assertExecutableJavaScript(compiled);
    return compiled;
  }

  isExecutableJavaScript(code: string | null | undefined): boolean {
    if (!code) return false;
    try {
      this.assertExecutableJavaScript(code);
      return true;
    } catch {
      return false;
    }
  }

  normalizeRecord(tableName: string, record: ScriptFields): ScriptFields {
    if (
      !this.isScriptTable(tableName) ||
      !record ||
      typeof record !== 'object'
    ) {
      return record;
    }

    if (tableName === 'enfyra_helper') assertSharedHelperName(record.name);
    const normalized = { ...record };

    normalized.scriptLanguage = this.normalizeLanguage(
      normalized.scriptLanguage,
    );
    normalized.compiledCode = this.compileSource(
      normalized.sourceCode,
      normalized.scriptLanguage,
    );
    if (
      tableName === 'enfyra_helper' &&
      normalized.isEnabled !== false &&
      !normalized.compiledCode
    ) {
      throw new Error('Enabled helper requires executable sourceCode');
    }

    return normalized;
  }

  normalizePatch(
    tableName: string,
    patch: ScriptFields,
    existing?: ScriptFields | null,
  ): ScriptFields {
    if (!this.isScriptTable(tableName) || !patch || typeof patch !== 'object') {
      return patch;
    }

    if (
      tableName === 'enfyra_helper' &&
      Object.prototype.hasOwnProperty.call(patch, 'name')
    )
      assertSharedHelperName(patch.name);
    const touchesSource = Object.prototype.hasOwnProperty.call(
      patch,
      'sourceCode',
    );
    const touchesLanguage = Object.prototype.hasOwnProperty.call(
      patch,
      'scriptLanguage',
    );
    const normalized: ScriptFields = { ...patch };

    if (
      tableName === 'enfyra_helper' &&
      (patch.isEnabled ?? existing?.isEnabled) !== false
    ) {
      const source = touchesSource ? patch.sourceCode : existing?.sourceCode;
      if (
        (touchesSource || patch.isEnabled === true) &&
        (source == null || source === '')
      ) {
        throw new Error('Enabled helper requires executable sourceCode');
      }
    }

    if (!touchesSource && !touchesLanguage) {
      delete normalized.compiledCode;
      return normalized;
    }
    if (!touchesSource && !existing) {
      throw new Error(
        'Existing script data is required when changing scriptLanguage.',
      );
    }

    let sourceCode: string | null | undefined;
    if (touchesSource) {
      sourceCode = patch.sourceCode;
    } else {
      sourceCode = existing?.sourceCode;
    }
    const scriptLanguage = touchesLanguage
      ? patch.scriptLanguage
      : existing?.scriptLanguage;

    if (touchesSource) {
      normalized.sourceCode = sourceCode ?? null;
    }
    normalized.scriptLanguage = this.normalizeLanguage(scriptLanguage);
    normalized.compiledCode = this.compileSource(
      sourceCode,
      normalized.scriptLanguage,
    );

    return normalized;
  }

  getExecutableScript(record: ScriptFields): string | null {
    return this.resolveExecutableScript(record).code;
  }

  normalizeFlowStepScript(record: any): any {
    if (!record || typeof record !== 'object') return record;
    if (record.type !== 'script' && record.type !== 'condition') return record;

    const normalized = { ...record };
    normalized.sourceCode = normalized.sourceCode ?? null;
    normalized.scriptLanguage = this.normalizeLanguage(
      normalized.scriptLanguage,
    );
    normalized.compiledCode = this.compileSource(
      normalized.sourceCode,
      normalized.scriptLanguage,
    );
    return normalized;
  }

  resolveExecutableScript(record: ScriptFields): ExecutableScriptResult {
    if (!record || typeof record !== 'object') {
      return {
        code: null,
        compiledCode: null,
        shouldPersistCompiledCode: false,
      };
    }

    if (typeof record.sourceCode === 'string' && record.sourceCode !== '') {
      const compiledCode = this.compileSource(
        record.sourceCode,
        record.scriptLanguage,
      );
      return {
        code: compiledCode,
        compiledCode,
        shouldPersistCompiledCode: compiledCode !== record.compiledCode,
      };
    }

    if (
      typeof record.compiledCode === 'string' &&
      record.compiledCode !== '' &&
      this.isExecutableJavaScript(record.compiledCode)
    ) {
      return {
        code: record.compiledCode,
        compiledCode: record.compiledCode,
        shouldPersistCompiledCode: false,
      };
    }

    return { code: null, compiledCode: null, shouldPersistCompiledCode: false };
  }

  repairContract(record: ScriptFields): ScriptContractRepairResult {
    const scriptLanguage = this.normalizeLanguage(record?.scriptLanguage);
    const sourceCode = record?.sourceCode ?? null;
    const compiledCode = this.compileSource(sourceCode, scriptLanguage);
    return {
      sourceCode,
      scriptLanguage,
      code: compiledCode,
      compiledCode,
      shouldPersistCompiledCode: compiledCode !== record?.compiledCode,
    };
  }

  assertThrowContract(sourceCode: string): void {
    const code = transformTemplateSyntax(sourceCode, 'validation');
    withTypeScript((tsLib) => {
      const sourceFile = tsLib.createSourceFile(
        'enfyra-script.ts',
        code,
        tsLib.ScriptTarget.Latest,
        true,
        tsLib.ScriptKind.TS,
      );

      const isThrowRoot = (node: ts.Node): boolean => {
        if (
          tsLib.isPropertyAccessExpression(node) &&
          tsLib.isIdentifier(node.expression) &&
          node.expression.text === '$ctx' &&
          node.name.text === '$throw'
        ) {
          return true;
        }
        return (
          tsLib.isElementAccessExpression(node) &&
          tsLib.isIdentifier(node.expression) &&
          node.expression.text === '$ctx' &&
          tsLib.isStringLiteral(node.argumentExpression) &&
          node.argumentExpression.text === '$throw'
        );
      };

      const visit = (node: ts.Node): void => {
        if (
          tsLib.isCallExpression(node) &&
          tsLib.isPropertyAccessExpression(node.expression) &&
          tsLib.isIdentifier(node.expression.expression) &&
          node.expression.expression.text === '$ctx' &&
          node.expression.name.text === '$throwAlias'
        ) {
          if (node.arguments.length !== 2) {
            throw new Error('@THROW status aliases require exactly one message');
          }
        }

        if (isThrowRoot(node)) {
          const methodAccess = node.parent;
          const call = methodAccess?.parent;
          if (
            !tsLib.isPropertyAccessExpression(node) ||
            !tsLib.isPropertyAccessExpression(methodAccess) ||
            methodAccess.expression !== node ||
            !['http', 'json'].includes(methodAccess.name.text) ||
            methodAccess.questionDotToken ||
            !tsLib.isCallExpression(call) ||
            call.expression !== methodAccess ||
            call.questionDotToken
          ) {
            throw new Error(
              '$throw exposes only .http(statusCode, message?) and .json(body, options?)',
            );
          }
          const body = call.arguments[0];
          if (body === undefined || call.arguments.length > 2) {
            throw new Error(
              methodAccess.name.text === 'http'
                ? '$throw.http accepts only statusCode and optional message'
                : '$throw.json accepts only body and optional options',
            );
          }
          if (methodAccess.name.text === 'json') {
            if (
              tsLib.isArrayLiteralExpression(body) ||
              tsLib.isStringLiteral(body) ||
              tsLib.isNumericLiteral(body) ||
              body.kind === tsLib.SyntaxKind.TrueKeyword ||
              body.kind === tsLib.SyntaxKind.FalseKeyword ||
              body.kind === tsLib.SyntaxKind.NullKeyword
            ) {
              throw new Error('$throw.json body must be a JSON object');
            }
            if (tsLib.isObjectLiteralExpression(body)) {
              const propertyName = (property: ts.ObjectLiteralElementLike) => {
                if (
                  (tsLib.isPropertyAssignment(property) ||
                    tsLib.isShorthandPropertyAssignment(property)) &&
                  (tsLib.isIdentifier(property.name) ||
                    tsLib.isStringLiteral(property.name))
                ) {
                  return property.name.text;
                }
                return undefined;
              };
              const reservedRootProperty = body.properties.find((property) =>
                ['success', 'statusCode'].includes(propertyName(property) ?? ''),
              );
              if (reservedRootProperty) {
                throw new Error(
                  '$throw.json body.success and body.statusCode are server-owned',
                );
              }
              const errorProperty = body.properties.find(
                (property) => propertyName(property) === 'error',
              );
              if (errorProperty && tsLib.isPropertyAssignment(errorProperty)) {
                const errorValue = errorProperty.initializer;
                if (
                  tsLib.isArrayLiteralExpression(errorValue) ||
                  tsLib.isStringLiteral(errorValue) ||
                  tsLib.isNumericLiteral(errorValue) ||
                  errorValue.kind === tsLib.SyntaxKind.TrueKeyword ||
                  errorValue.kind === tsLib.SyntaxKind.FalseKeyword ||
                  errorValue.kind === tsLib.SyntaxKind.NullKeyword
                ) {
                  throw new Error('$throw.json body.error must be a JSON object');
                }
                if (
                  tsLib.isObjectLiteralExpression(errorValue) &&
                  errorValue.properties.some(
                    (property) => propertyName(property) === 'statusCode',
                  )
                ) {
                  throw new Error(
                    '$throw.json body.error.statusCode is not allowed; use options.statusCode',
                  );
                }
              }
            }
          }
        }

        tsLib.forEachChild(node, visit);
      };

      visit(sourceFile);
    });
  }

  extractLiteralRequirePackages(code: string | null | undefined): readonly string[] {
    if (!code) return [];
    const sourceText = String(code);
    if (!sourceText.includes('require')) {
      return [];
    }
    return scanLiteralRequirePackages(sourceText);
  }

  private transpileTypeScript(transformedCode: string): string {
    return withTypeScript((tsLib) => {
      const result = tsLib.transpileModule(transformedCode, {
        compilerOptions: {
          target: tsLib.ScriptTarget.ES2022,
          module: tsLib.ModuleKind.CommonJS,
          importsNotUsedAsValues: tsLib.ImportsNotUsedAsValues.Remove,
          sourceMap: false,
          inlineSourceMap: false,
          inlineSources: false,
        },
        reportDiagnostics: true,
      });

      const error = result.diagnostics?.find(
        (diagnostic) => diagnostic.category === tsLib.DiagnosticCategory.Error,
      );
      if (error) {
        throw new Error(
          tsLib.flattenDiagnosticMessageText(error.messageText, '\n'),
        );
      }

      return result.outputText.trimEnd();
    });
  }

  private assertExecutableJavaScript(code: string | null): void {
    if (!code) return;
    new AsyncFunction(`"use strict";\n${code}\n`);
  }
}

const REGEX_PRECEDING_KEYWORDS = new Set([
  'return',
  'throw',
  'case',
  'in',
  'of',
  'instanceof',
  'typeof',
  'void',
  'delete',
  'new',
  'yield',
  'await',
  'else',
  'do',
]);

const NON_CALL_PRECEDING_KEYWORDS = new Set([
  'function',
  'class',
  'const',
  'let',
  'var',
]);

const REGEX_PRECEDING_PUNCT = new Set([
  '(',
  ',',
  '=',
  ':',
  ';',
  '!',
  '?',
  '&',
  '|',
  '{',
  '}',
  '[',
  '~',
  '^',
  '+',
  '-',
  '*',
  '%',
  '<',
  '>',
]);

function isIdentStart(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (
    (code >= 65 && code <= 90) ||
    (code >= 97 && code <= 122) ||
    code === 95 ||
    code === 36
  );
}

function isIdentPart(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (
    (code >= 65 && code <= 90) ||
    (code >= 97 && code <= 122) ||
    (code >= 48 && code <= 57) ||
    code === 95 ||
    code === 36
  );
}

function skipWsAndComments(src: string, i: number): number {
  const len = src.length;
  while (i < len) {
    const ch = src[i]!;
    if (ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r' || ch === '\v' || ch === '\f') {
      i += 1;
      continue;
    }
    if (ch === '/' && src[i + 1] === '/') {
      i += 2;
      while (i < len && src[i] !== '\n' && src[i] !== '\r') i += 1;
      continue;
    }
    if (ch === '/' && src[i + 1] === '*') {
      i += 2;
      while (i + 1 < len && !(src[i] === '*' && src[i + 1] === '/')) i += 1;
      i = i + 1 < len ? i + 2 : len;
      continue;
    }
    break;
  }
  return i;
}

function readEscapeSequence(src: string, i: number): { value: string; next: number } {
  if (i >= src.length) return { value: '', next: i };
  const ch = src[i]!;
  switch (ch) {
    case 'n': return { value: '\n', next: i + 1 };
    case 'r': return { value: '\r', next: i + 1 };
    case 't': return { value: '\t', next: i + 1 };
    case 'b': return { value: '\b', next: i + 1 };
    case 'f': return { value: '\f', next: i + 1 };
    case 'v': return { value: '\v', next: i + 1 };
    case '0': return { value: '\0', next: i + 1 };
    case '\n': return { value: '', next: i + 1 };
    case '\r': return { value: '', next: src[i + 1] === '\n' ? i + 2 : i + 1 };
    case 'x': {
      const hex = src.slice(i + 1, i + 3);
      if (/^[0-9a-fA-F]{2}$/.test(hex)) {
        return { value: String.fromCharCode(parseInt(hex, 16)), next: i + 3 };
      }
      return { value: ch, next: i + 1 };
    }
    case 'u': {
      if (src[i + 1] === '{') {
        const end = src.indexOf('}', i + 2);
        if (end !== -1) {
          const hex = src.slice(i + 2, end);
          if (/^[0-9a-fA-F]+$/.test(hex)) {
            const cp = parseInt(hex, 16);
            if (cp <= 0x10ffff) {
              return { value: String.fromCodePoint(cp), next: end + 1 };
            }
          }
        }
      } else {
        const hex = src.slice(i + 1, i + 5);
        if (/^[0-9a-fA-F]{4}$/.test(hex)) {
          return { value: String.fromCharCode(parseInt(hex, 16)), next: i + 5 };
        }
      }
      return { value: ch, next: i + 1 };
    }
    default:
      return { value: ch, next: i + 1 };
  }
}

function readSimpleStringArg(
  src: string,
  start: number,
): { value: string; next: number } | null {
  const quote = src[start];
  if (quote !== "'" && quote !== '"' && quote !== '`') return null;
  let i = start + 1;
  let out = '';
  const len = src.length;
  while (i < len) {
    const ch = src[i]!;
    if (ch === '\\') {
      const esc = readEscapeSequence(src, i + 1);
      out += esc.value;
      i = esc.next;
      continue;
    }
    if (quote === '`' && ch === '$' && src[i + 1] === '{') {
      return null;
    }
    if (ch === quote) {
      return { value: out, next: i + 1 };
    }
    if (quote !== '`' && (ch === '\n' || ch === '\r')) {
      return null;
    }
    out += ch;
    i += 1;
  }
  return null;
}

function skipRegexLiteral(src: string, start: number): number {
  let i = start + 1;
  let inClass = false;
  const len = src.length;
  while (i < len) {
    const ch = src[i]!;
    if (ch === '\\') {
      i += 2;
      continue;
    }
    if (ch === '[') {
      inClass = true;
    } else if (ch === ']') {
      inClass = false;
    } else if (ch === '/' && !inClass) {
      i += 1;
      while (i < len && isIdentPart(src[i]!)) i += 1;
      return i;
    } else if (ch === '\n' || ch === '\r') {
      return start + 1;
    }
    i += 1;
  }
  return i;
}

function scanLiteralRequirePackages(src: string): readonly string[] {
  const referenced = new Set<string>();
  const len = src.length;
  const templateBraceStack: number[] = [];
  let i = 0;
  let prevToken = '';

  const canStartRegex = () =>
    prevToken === '' ||
    REGEX_PRECEDING_PUNCT.has(prevToken) ||
    REGEX_PRECEDING_KEYWORDS.has(prevToken);

  while (i < len) {
    i = skipWsAndComments(src, i);
    if (i >= len) break;
    const ch = src[i]!;

    if (ch === "'" || ch === '"') {
      i += 1;
      while (i < len) {
        const sc = src[i]!;
        if (sc === '\\') {
          i += 2;
          continue;
        }
        if (sc === ch) {
          i += 1;
          break;
        }
        i += 1;
      }
      prevToken = 'str';
      continue;
    }

    if (ch === '`') {
      i += 1;
      while (i < len) {
        const tc = src[i]!;
        if (tc === '\\') {
          i += 2;
          continue;
        }
        if (tc === '$' && src[i + 1] === '{') {
          templateBraceStack.push(0);
          i += 2;
          prevToken = '{';
          break;
        }
        if (tc === '`') {
          i += 1;
          prevToken = 'str';
          break;
        }
        i += 1;
      }
      continue;
    }

    if (ch === '/' && canStartRegex()) {
      i = skipRegexLiteral(src, i);
      prevToken = 'regex';
      continue;
    }

    if (templateBraceStack.length > 0) {
      if (ch === '{') {
        templateBraceStack[templateBraceStack.length - 1] =
          templateBraceStack[templateBraceStack.length - 1]! + 1;
        i += 1;
        prevToken = '{';
        continue;
      }
      if (ch === '}') {
        const depth = templateBraceStack[templateBraceStack.length - 1]!;
        if (depth === 0) {
          templateBraceStack.pop();
          i += 1;
          while (i < len) {
            const tc = src[i]!;
            if (tc === '\\') {
              i += 2;
              continue;
            }
            if (tc === '$' && src[i + 1] === '{') {
              templateBraceStack.push(0);
              i += 2;
              prevToken = '{';
              break;
            }
            if (tc === '`') {
              i += 1;
              prevToken = 'str';
              break;
            }
            i += 1;
          }
          continue;
        }
        templateBraceStack[templateBraceStack.length - 1] = depth - 1;
        i += 1;
        prevToken = '}';
        continue;
      }
    }

    if (isIdentStart(ch)) {
      const start = i;
      i += 1;
      while (i < len && isIdentPart(src[i]!)) i += 1;
      const ident = src.slice(start, i);
      if (
        ident === 'require' &&
        prevToken !== '.' &&
        prevToken !== '?.' &&
        !NON_CALL_PRECEDING_KEYWORDS.has(prevToken)
      ) {
        const parenPos = skipWsAndComments(src, i);
        if (src[parenPos] === '(') {
          const argPos = skipWsAndComments(src, parenPos + 1);
          const arg = readSimpleStringArg(src, argPos);
          if (arg) {
            let afterArg = skipWsAndComments(src, arg.next);
            if (src[afterArg] === ',') {
              afterArg = skipWsAndComments(src, afterArg + 1);
            }
            if (src[afterArg] === ')') {
              referenced.add(arg.value);
              i = afterArg + 1;
              prevToken = ')';
              continue;
            }
          }
        }
      }
      prevToken = ident;
      continue;
    }

    if (ch === '?' && src[i + 1] === '.') {
      prevToken = '?.';
      i += 2;
      continue;
    }

    prevToken = ch;
    i += 1;
  }

  return [...referenced];
}

const scriptContractService = new ScriptContractService();

export function compileScriptSource(
  sourceCode: string | null | undefined,
  scriptLanguage: unknown,
): string | null {
  return scriptContractService.compileSource(sourceCode, scriptLanguage);
}

export function assertScriptSourceContract(sourceCode: string): void {
  scriptContractService.assertThrowContract(sourceCode);
}

export function normalizeScriptRecord(
  tableName: string,
  record: ScriptFields,
): ScriptFields {
  return scriptContractService.normalizeRecord(tableName, record);
}

export function normalizeScriptPatch(
  tableName: string,
  patch: ScriptFields,
  existing?: ScriptFields | null,
): ScriptFields {
  return scriptContractService.normalizePatch(tableName, patch, existing);
}

export function resolveExecutableScript(
  record: ScriptFields,
): ExecutableScriptResult {
  return scriptContractService.resolveExecutableScript(record);
}

export function normalizeFlowStepScript(record: any): any {
  return scriptContractService.normalizeFlowStepScript(record);
}

export function extractLiteralRequirePackages(
  code: string | null | undefined,
): readonly string[] {
  return scriptContractService.extractLiteralRequirePackages(code);
}
