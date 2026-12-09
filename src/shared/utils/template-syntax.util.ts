import type * as ts from 'typescript';
import { withTypeScript } from './typescript-compiler.util';

const TEMPLATE_MAPPINGS: Record<string, string> = {
  '@CACHE': '$ctx.$cache',
  '@REPOS': '$ctx.$repos',
  '@HELPERS': '$ctx.$helpers',
  '@STORAGE': '$ctx.$storage',
  '@FETCH': '$ctx.$helpers.$fetch',
  '@LOGS': '$ctx.$logs',
  '@BODY': '$ctx.$body',
  '@ENV': '$ctx.$env',
  '@DATA': '$ctx.$data',
  '@PARAMS': '$ctx.$params',
  '@QUERY': '$ctx.$query',
  '@USER': '$ctx.$user',
  '@REQ': '$ctx.$req',
  '@RES': '$ctx.$res',
  '@SHARE': '$ctx.$share',
  '@API': '$ctx.$api',
  '@UPLOADED_FILE': '$ctx.$uploadedFile',
  '@PKGS': '$ctx.$pkgs',
  '@SOCKET': '$ctx.$socket',
  '@TRIGGER': '$ctx.$trigger',
  '@TRANSACTION': '$ctx.$transaction',
  '@FLOW': '$ctx.$flow',
  '@FLOW_PAYLOAD': '$ctx.$flow.$payload',
  '@FLOW_LAST': '$ctx.$flow.$last',
  '@FLOW_META': '$ctx.$flow.$meta',
  '@THROW': '$ctx.$throw',
  '@ERROR': '$ctx.$error',
  '@STATUS': '$ctx.$statusCode',
};

const CODE = 0;
const STRING_DOUBLE = 1;
const STRING_SINGLE = 2;
const TEMPLATE = 3;
const COMMENT_LINE = 4;
const COMMENT_BLOCK = 5;
const THROW_ALIAS_STATUS = new Map<string, number>([
  ['@THROW400', 400],
  ['@THROW401', 401],
  ['@THROW403', 403],
  ['@THROW404', 404],
  ['@THROW409', 409],
  ['@THROW422', 422],
  ['@THROW429', 429],
  ['@THROW500', 500],
  ['@THROW503', 503],
]);

interface SourceRange {
  start: number;
  end: number;
}

function findRegularExpressionRanges(code: string): SourceRange[] {
  if (!code.includes('/')) return [];
  const maskedCode = code.replace(
    /@[A-Z0-9_]+|[#%][A-Za-z_][A-Za-z0-9_]*/g,
    (token) => '_'.repeat(token.length),
  );
  return withTypeScript((tsLib) => {
    let sourceFile: ts.SourceFile;
    try {
      sourceFile = tsLib.createSourceFile(
        'enfyra-script.ts',
        maskedCode,
        tsLib.ScriptTarget.Latest,
        true,
        tsLib.ScriptKind.TS,
      );
    } catch {
      return [];
    }
    const ranges: SourceRange[] = [];

    const visit = (node: ts.Node) => {
      if (tsLib.isRegularExpressionLiteral(node)) {
        ranges.push({ start: node.getStart(sourceFile), end: node.end });
      }
      tsLib.forEachChild(node, visit);
    };

    visit(sourceFile);
    return ranges.sort((left, right) => left.start - right.start);
  });
}

function isIdentifierStart(char: string | undefined): boolean {
  return !!char && /[A-Za-z_]/.test(char);
}

function isIdentifierChar(char: string | undefined): boolean {
  return !!char && /[A-Za-z0-9_]/.test(char);
}

export function transformTemplateSyntax(
  code: string,
  throwAliasMode: 'http' | 'validation' = 'http',
): string {
  if (!code.includes('@') && !code.includes('#') && !code.includes('%')) {
    return code;
  }
  const len = code.length;
  let result = '';
  let pos = 0;
  let state = CODE;
  let templateExprDepth = 0;
  let braceDepth = 0;
  const regularExpressionRanges = findRegularExpressionRanges(code);
  let regularExpressionIndex = 0;

  while (pos < len) {
    let regularExpression = regularExpressionRanges[regularExpressionIndex];
    while (regularExpression && regularExpression.end <= pos) {
      regularExpressionIndex++;
      regularExpression = regularExpressionRanges[regularExpressionIndex];
    }
    if (
      state === CODE &&
      regularExpression &&
      regularExpression.start === pos
    ) {
      result += code.slice(regularExpression.start, regularExpression.end);
      pos = regularExpression.end;
      regularExpressionIndex++;
      continue;
    }

    const char = code[pos];
    const next = code[pos + 1];

    switch (state) {
      case CODE:
        if (char === '"') {
          state = STRING_DOUBLE;
          result += char;
          pos++;
        } else if (char === "'") {
          state = STRING_SINGLE;
          result += char;
          pos++;
        } else if (char === '`') {
          state = TEMPLATE;
          result += char;
          pos++;
        } else if (char === '/' && next === '/') {
          state = COMMENT_LINE;
          result += char + next;
          pos += 2;
        } else if (char === '/' && next === '*') {
          state = COMMENT_BLOCK;
          result += char + next;
          pos += 2;
        } else if (char === '@') {
          const start = pos;
          pos++;

          while (pos < len) {
            const c = code.charAt(pos);
            if ((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c === '_') {
              pos++;
            } else {
              break;
            }
          }

          const identifier = code.substring(start, pos);
          const throwStatus = THROW_ALIAS_STATUS.get(identifier);
          let callStart = pos;
          while (callStart < len && /\s/.test(code.charAt(callStart))) callStart++;
          if (throwStatus && code[callStart] === '(') {
            result += throwAliasMode === 'validation'
              ? `$ctx.$throwAlias(${throwStatus}`
              : `$ctx.$throw.http(${throwStatus}`;
            if (code[callStart + 1] !== ')') result += ', ';
            pos = callStart + 1;
          } else {
            const mapped = TEMPLATE_MAPPINGS[identifier];
            result += mapped || identifier;
          }
        } else if (char === '#' || char === '%') {
          const start = pos;
          const registry = char === '#' ? '$ctx.$repos.' : '$ctx.$pkgs.';
          pos++;

          if (!isIdentifierStart(code[pos])) {
            result += char;
          } else {
            pos++;
            while (pos < len && isIdentifierChar(code[pos])) pos++;
            result += registry + code.substring(start + 1, pos);
          }
        } else if (char === '{') {
          if (templateExprDepth > 0) braceDepth++;
          result += char;
          pos++;
        } else if (char === '}' && templateExprDepth > 0) {
          if (braceDepth > 0) {
            braceDepth--;
            result += char;
            pos++;
          } else {
            templateExprDepth--;
            result += char;
            pos++;
            state = TEMPLATE;
          }
        } else {
          result += char;
          pos++;
        }
        break;

      case STRING_DOUBLE:
        result += char;
        if (char === '\\') {
          pos++;
          if (pos < len) {
            result += code[pos];
            pos++;
          }
        } else if (char === '"') {
          state = CODE;
          pos++;
        } else {
          pos++;
        }
        break;

      case STRING_SINGLE:
        result += char;
        if (char === '\\') {
          pos++;
          if (pos < len) {
            result += code[pos];
            pos++;
          }
        } else if (char === "'") {
          state = CODE;
          pos++;
        } else {
          pos++;
        }
        break;

      case TEMPLATE:
        result += char;
        if (char === '\\') {
          pos++;
          if (pos < len) {
            result += code[pos];
            pos++;
          }
        } else if (char === '`') {
          state = CODE;
          pos++;
        } else if (char === '$' && next === '{') {
          templateExprDepth++;
          braceDepth = 0;
          result += next;
          pos += 2;
          state = CODE;
        } else {
          pos++;
        }
        break;

      case COMMENT_LINE:
        result += char;
        pos++;
        if (char === '\n') state = CODE;
        break;

      case COMMENT_BLOCK:
        result += char;
        if (char === '*' && next === '/') {
          result += next;
          pos += 2;
          state = CODE;
        } else {
          pos++;
        }
        break;
    }
  }

  return result;
}
