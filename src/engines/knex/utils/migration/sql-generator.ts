const MYSQL_DEFAULT_UNSUPPORTED_TYPES = new Set([
  'array-select',
  'blob',
  'code',
  'json',
  'longtext',
  'richtext',
  'simple-json',
  'text',
]);

export function supportsSqlColumnDefault(
  col: any,
  dbType: 'mysql' | 'postgres' | string = 'mysql',
): boolean {
  const normalizedDbType = dbType === 'pg' ? 'postgres' : dbType;
  const type = String(col?.type || '').toLowerCase();

  if (normalizedDbType === 'mysql') {
    return !MYSQL_DEFAULT_UNSUPPORTED_TYPES.has(type);
  }

  return true;
}

function resolveBoundedIntOption(
  value: unknown,
  fallback: number,
  min: number,
  max: number,
  label: string,
): number {
  if (value === undefined || value === null || value === '') return fallback;
  if (
    typeof value !== 'number' &&
    !(typeof value === 'string' && /^-?\d+$/.test(value.trim()))
  ) {
    throw new Error(`Invalid SQL column ${label}: ${String(value)}`);
  }
  const num = typeof value === 'number' ? value : Number(value.trim());
  if (!Number.isInteger(num) || num < min || num > max) {
    throw new Error(`Invalid SQL column ${label}: ${String(value)}`);
  }
  return num;
}

function escapeSqlStringLiteral(
  value: string,
  dbType: 'mysql' | 'postgres',
): string {
  const escaped = dbType === 'mysql' ? value.replace(/\\/g, '\\\\') : value;
  return `'${escaped.replace(/'/g, "''")}'`;
}

export function generateColumnDefinition(
  col: any,
  dbType: 'mysql' | 'postgres' = 'mysql',
): string {
  let definition = '';
  switch (col.type) {
    case 'uuid':
      if (dbType === 'postgres') {
        definition = 'UUID';
      } else {
        definition = 'CHAR(36)';
      }
      break;
    case 'int':
      if (col.isPrimary) {
        if (dbType === 'postgres') {
          definition = 'SERIAL';
        } else {
          definition = 'INT UNSIGNED AUTO_INCREMENT';
        }
      } else {
        if (dbType === 'postgres') {
          definition = 'INTEGER';
        } else {
          definition = 'INT UNSIGNED';
        }
      }
      break;
    case 'bigint':
      if (dbType === 'postgres') {
        definition = 'BIGINT';
      } else {
        definition = 'BIGINT';
      }
      break;
    case 'richtext':
    case 'code':
      if (dbType === 'postgres') {
        definition = 'TEXT';
      } else {
        definition = 'LONGTEXT';
      }
      break;
    case 'varchar': {
      const length = resolveBoundedIntOption(
        col.options?.length,
        255,
        1,
        65_535,
        'varchar length',
      );
      definition = `VARCHAR(${length})`;
      break;
    }
    case 'text':
      definition = 'TEXT';
      break;
    case 'longtext':
      if (dbType === 'postgres') {
        definition = 'TEXT';
      } else {
        definition = 'LONGTEXT';
      }
      break;
    case 'boolean':
      if (dbType === 'postgres') {
        definition = 'BOOLEAN';
      } else {
        definition = 'BOOLEAN';
      }
      break;
    case 'date':
      definition = 'DATE';
      break;
    case 'datetime':
    case 'timestamp':
      definition = dbType === 'postgres' ? 'TIMESTAMPTZ' : 'DATETIME(3)';
      break;
    case 'decimal': {
      const maxPrecision = dbType === 'postgres' ? 1000 : 65;
      const precision = resolveBoundedIntOption(
        col.options?.precision,
        10,
        1,
        maxPrecision,
        'decimal precision',
      );
      const maxScale =
        dbType === 'postgres' ? precision : Math.min(precision, 30);
      const scale = resolveBoundedIntOption(
        col.options?.scale,
        2,
        0,
        maxScale,
        'decimal scale',
      );
      definition = `DECIMAL(${precision}, ${scale})`;
      break;
    }
    case 'float':
      if (dbType === 'postgres') {
        definition = 'DOUBLE PRECISION';
      } else {
        definition = 'FLOAT';
      }
      break;
    case 'simple-json':
      definition = dbType === 'mysql' ? 'LONGTEXT' : 'TEXT';
      break;
    case 'array-select':
    case 'json':
      definition = dbType === 'postgres' ? 'JSONB' : 'LONGTEXT';
      break;
    case 'enum':
      if (dbType === 'postgres' && Array.isArray(col.options)) {
        throw new Error(
          `PostgreSQL enum column ${col.name} requires native enum planning`,
        );
      } else if (Array.isArray(col.options)) {
        const enumValues = col.options
          .map((opt: any) => escapeSqlStringLiteral(String(opt), dbType))
          .join(', ');
        definition = `ENUM(${enumValues})`;
      } else {
        definition = 'VARCHAR(255)';
      }
      break;
    default:
      definition = 'VARCHAR(255)';
  }
  if (col.isPrimary) {
    if (col.type === 'uuid') {
      definition += ' PRIMARY KEY';
    }
  }
  if (col.isNullable === false && !col.isPrimary) {
    definition += ' NOT NULL';
  }
  if (
    col.defaultValue !== null &&
    col.defaultValue !== undefined &&
    supportsSqlColumnDefault(col, dbType)
  ) {
    const colTypeLower = String(col.type).toLowerCase();
    const isBooleanColumn = colTypeLower === 'boolean';
    const isTemporalCol =
      colTypeLower === 'datetime' ||
      colTypeLower === 'timestamp' ||
      colTypeLower === 'date';
    let defaultVal = col.defaultValue;
    if (isBooleanColumn) {
      if (typeof defaultVal === 'number') {
        defaultVal = defaultVal === 1;
      } else if (typeof defaultVal === 'string') {
        const trimmed = defaultVal.trim().toLowerCase();
        if (trimmed === '1' || trimmed === 'true') defaultVal = true;
        else if (trimmed === '0' || trimmed === 'false') defaultVal = false;
      }
    }
    if (
      isTemporalCol &&
      typeof defaultVal === 'string' &&
      (defaultVal.trim().toUpperCase() === 'CURRENT_TIMESTAMP' ||
        defaultVal.trim().toLowerCase() === 'now' ||
        defaultVal.trim().toUpperCase() === 'NOW()')
    ) {
      definition +=
        dbType === 'postgres'
          ? ' DEFAULT CURRENT_TIMESTAMP'
          : colTypeLower === 'datetime'
            ? ' DEFAULT CURRENT_TIMESTAMP(3)'
            : ' DEFAULT CURRENT_TIMESTAMP';
    } else if (typeof defaultVal === 'string' && !isBooleanColumn) {
      definition += ` DEFAULT ${escapeSqlStringLiteral(defaultVal, dbType)}`;
    } else if (typeof defaultVal === 'boolean') {
      if (dbType === 'postgres') {
        definition += ` DEFAULT ${defaultVal ? 'true' : 'false'}`;
      } else {
        definition += ` DEFAULT ${defaultVal ? 1 : 0}`;
      }
    } else {
      definition += ` DEFAULT ${typeof defaultVal === 'number' ? defaultVal : `'${String(defaultVal).replace(/'/g, "''")}'`}`;
    }
  }
  return definition;
}
