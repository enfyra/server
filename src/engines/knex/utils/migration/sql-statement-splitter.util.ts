export function splitSqlStatements(sql: string, dbType?: string): string[] {
  if (!sql) return [];

  const isMysqlLike = /mysql|maria/i.test(String(dbType ?? ''));
  const statements: string[] = [];
  let buffer = '';
  let i = 0;

  while (i < sql.length) {
    const ch = sql[i]!;
    const next = sql[i + 1];

    if (ch === "'") {
      buffer += ch;
      i++;
      while (i < sql.length) {
        const cur = sql[i]!;
        buffer += cur;
        if (isMysqlLike && cur === '\\' && i + 1 < sql.length) {
          buffer += sql[i + 1]!;
          i += 2;
          continue;
        }
        if (cur === "'") {
          if (sql[i + 1] === "'") {
            buffer += "'";
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }

    if (ch === '"') {
      buffer += ch;
      i++;
      while (i < sql.length) {
        const cur = sql[i]!;
        buffer += cur;
        if (isMysqlLike && cur === '\\' && i + 1 < sql.length) {
          buffer += sql[i + 1]!;
          i += 2;
          continue;
        }
        if (cur === '"') {
          if (sql[i + 1] === '"') {
            buffer += '"';
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }

    if (ch === '`') {
      buffer += ch;
      i++;
      while (i < sql.length) {
        const cur = sql[i]!;
        buffer += cur;
        if (cur === '`') {
          if (sql[i + 1] === '`') {
            buffer += '`';
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }

    if (!isMysqlLike && ch === '$') {
      const match = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.exec(sql.slice(i));
      if (match) {
        const dollarTag = match[0];
        buffer += dollarTag;
        i += dollarTag.length;
        const closeIdx = sql.indexOf(dollarTag, i);
        if (closeIdx === -1) {
          buffer += sql.slice(i);
          i = sql.length;
        } else {
          buffer += sql.slice(i, closeIdx + dollarTag.length);
          i = closeIdx + dollarTag.length;
        }
        continue;
      }
    }

    if (ch === '-' && next === '-') {
      const newlineIdx = sql.indexOf('\n', i);
      if (newlineIdx === -1) {
        buffer += sql.slice(i);
        i = sql.length;
      } else {
        buffer += sql.slice(i, newlineIdx + 1);
        i = newlineIdx + 1;
      }
      continue;
    }

    if (isMysqlLike && ch === '#') {
      const newlineIdx = sql.indexOf('\n', i);
      if (newlineIdx === -1) {
        buffer += sql.slice(i);
        i = sql.length;
      } else {
        buffer += sql.slice(i, newlineIdx + 1);
        i = newlineIdx + 1;
      }
      continue;
    }

    if (ch === '/' && next === '*') {
      const closeIdx = sql.indexOf('*/', i + 2);
      if (closeIdx === -1) {
        buffer += sql.slice(i);
        i = sql.length;
      } else {
        buffer += sql.slice(i, closeIdx + 2);
        i = closeIdx + 2;
      }
      continue;
    }

    if (ch === ';') {
      const trimmed = buffer.trim();
      if (trimmed.length > 0) {
        statements.push(trimmed);
      }
      buffer = '';
      i++;
      continue;
    }

    buffer += ch;
    i++;
  }

  const trailing = buffer.trim();
  if (trailing.length > 0) {
    statements.push(trailing);
  }

  return statements;
}
