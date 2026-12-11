import type * as ts from 'typescript';
import { transformTemplateSyntax } from './template-syntax.util';
import { SCRIPT_TABLE_NAME_SET } from './script-table-contract.constants';
import { assertSharedHelperName } from './shared-helper-name.util';
import { withTypeScript } from './typescript-compiler.util';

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
    if (!sourceText.includes('require') && !sourceText.includes('\\')) {
      return [];
    }
    return withTypeScript((tsLib) => {
      const referenced = new Set<string>();
      const source = tsLib.createSourceFile(
        'package-references.js',
        sourceText,
        tsLib.ScriptTarget.Latest,
        false,
        tsLib.ScriptKind.JS,
      );
      const visit = (node: ts.Node): void => {
        if (
          tsLib.isCallExpression(node) &&
          tsLib.isIdentifier(node.expression) &&
          node.expression.text === 'require' &&
          node.arguments.length === 1
        ) {
          const firstArg = node.arguments[0];
          if (firstArg && tsLib.isStringLiteralLike(firstArg)) {
            referenced.add(firstArg.text);
          }
        }
        tsLib.forEachChild(node, visit);
      };
      visit(source);
      return [...referenced];
    });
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
    withTypeScript((tsLib) => {
      const result = tsLib.transpileModule(
        `async function __validate__() {\n"use strict";\n${code}\n}`,
        {
          compilerOptions: {
            allowJs: true,
            target: tsLib.ScriptTarget.ES2022,
          },
          fileName: 'script.js',
          reportDiagnostics: true,
        },
      );
      const error = result.diagnostics?.find(
        (diagnostic) => diagnostic.category === tsLib.DiagnosticCategory.Error,
      );
      if (error) {
        throw new Error(
          tsLib.flattenDiagnosticMessageText(error.messageText, '\n'),
        );
      }
    });
  }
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
