import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
} from 'node:crypto';

const ENCRYPTED_PREFIX = 'enc:v1:';
const KEY_ENV = 'SECRET_KEY';
const EMPTY_ENCRYPTED_COLUMNS: readonly string[] = [];
const encryptedColumnsCache = new WeakMap<object, readonly string[]>();
let cachedSecret: string | undefined;
let cachedMasterKey: Buffer | undefined;

function getMasterKey(): Buffer {
  const value = process.env[KEY_ENV];
  if (!value) throw new Error(`${KEY_ENV} is required`);
  if (value === cachedSecret && cachedMasterKey) {
    return cachedMasterKey;
  }
  const derived = createHash('sha256')
    .update('enfyra-data-encryption-v1:')
    .update(value)
    .digest();
  cachedSecret = value;
  cachedMasterKey = derived;
  return derived;
}

function getEncryptedColumnNames(columns: unknown): readonly string[] {
  if (!Array.isArray(columns) || columns.length === 0) {
    return EMPTY_ENCRYPTED_COLUMNS;
  }
  const cached = encryptedColumnsCache.get(columns);
  if (cached !== undefined) {
    return cached;
  }
  const encrypted: string[] = [];
  for (const column of columns) {
    if (column?.isEncrypted === true && typeof column.name === 'string') {
      encrypted.push(column.name);
    }
  }
  const result = encrypted.length === 0 ? EMPTY_ENCRYPTED_COLUMNS : encrypted;
  encryptedColumnsCache.set(columns, result);
  return result;
}

function encode(value: Buffer): string {
  return value.toString('base64url');
}

function decode(value: string): Buffer {
  return Buffer.from(value, 'base64url');
}

export function isEncryptedFieldValue(value: unknown): boolean {
  return typeof value === 'string' && value.startsWith(ENCRYPTED_PREFIX);
}

export function encodeEncryptedFieldPlainValue(value: unknown): string {
  if (isEncryptedFieldValue(value)) {
    throw new Error('Encrypted field values must be submitted as plaintext');
  }

  const plaintext = JSON.stringify({ value });
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', getMasterKey(), iv, {
    authTagLength: 16,
  });
  const encrypted = Buffer.concat([
    cipher.update(plaintext, 'utf8'),
    cipher.final(),
  ]);
  const tag = cipher.getAuthTag();
  return `${ENCRYPTED_PREFIX}${encode(iv)}:${encode(tag)}:${encode(encrypted)}`;
}

export function decodeEncryptedFieldValue(value: unknown): unknown {
  if (!isEncryptedFieldValue(value)) return value;

  const text = String(value);
  const parts = text.slice(ENCRYPTED_PREFIX.length).split(':');
  const [ivText, tagText, encryptedText] = parts;
  if (
    parts.length !== 3 ||
    ivText === undefined ||
    tagText === undefined ||
    encryptedText === undefined
  ) {
    throw new Error('Invalid encrypted field format');
  }

  const iv = decode(ivText);
  const tag = decode(tagText);
  if (iv.length !== 12 || tag.length !== 16) {
    throw new Error('Invalid encrypted field format');
  }

  const decipher = createDecipheriv('aes-256-gcm', getMasterKey(), iv, {
    authTagLength: 16,
  });
  decipher.setAuthTag(tag);
  const decrypted = Buffer.concat([
    decipher.update(decode(encryptedText)),
    decipher.final(),
  ]).toString('utf8');

  const payload = JSON.parse(decrypted);
  return payload?.value;
}

export function encryptRecordFields(record: any, columns: any[]): any {
  if (!record || typeof record !== 'object' || Array.isArray(record)) {
    return record;
  }

  const encryptedFields = getEncryptedColumnNames(columns);
  if (encryptedFields.length === 0) {
    return record;
  }

  let next = record;
  for (const field of encryptedFields) {
    if (!(field in next)) continue;
    const value = next[field];
    if (value === null || value === undefined) continue;
    if (next === record) next = { ...record };
    next[field] = encodeEncryptedFieldPlainValue(value);
  }
  return next;
}

export function decryptRecordFields(record: any, columns: any[]): any {
  if (!record || typeof record !== 'object' || Array.isArray(record)) {
    return record;
  }

  const encryptedFields = getEncryptedColumnNames(columns);
  if (encryptedFields.length === 0) {
    return record;
  }

  let next = record;
  for (const field of encryptedFields) {
    if (!(field in next)) continue;
    const value = next[field];
    if (!isEncryptedFieldValue(value)) continue;
    if (next === record) next = { ...record };
    next[field] = decodeEncryptedFieldValue(value);
  }
  return next;
}

export function decryptResultFields(result: any, columns: any[]): any {
  const encryptedFields = getEncryptedColumnNames(columns);
  if (encryptedFields.length === 0) {
    return result;
  }
  if (Array.isArray(result)) {
    let out = result;
    for (let i = 0; i < result.length; i++) {
      const row = result[i];
      const next = decryptRecordFields(row, columns);
      if (next !== row) {
        if (out === result) out = result.slice();
        out[i] = next;
      }
    }
    return out;
  }
  return decryptRecordFields(result, columns);
}
