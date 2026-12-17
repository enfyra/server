import {
  getMongoObjectIdCtor,
  isMongoObjectId,
} from '../../../shared/utils/mongo-object-id.util';

const LONG_BSON_TYPE = 'Long';

function isBsonLong(value: any): boolean {
  return (
    value !== null &&
    typeof value === 'object' &&
    value._bsontype === LONG_BSON_TYPE &&
    typeof value.toString === 'function'
  );
}

/**
 * BSON has no `toJSON` on `Long`, so a 64-bit column reaches the client as
 * `{ high, low, unsigned }` and GraphQL's `String` scalar refuses it outright.
 * A decimal string carries the full 64-bit value exactly, which is what the SQL
 * side already returns for `bigint`, so both backends read back the same shape.
 */
export function normalizeBsonLongs(doc: any): any {
  if (doc === null || typeof doc !== 'object') return doc;
  if (isBsonLong(doc)) return doc.toString();
  if (
    doc instanceof Date ||
    Buffer.isBuffer(doc) ||
    ArrayBuffer.isView(doc) ||
    doc instanceof ArrayBuffer
  ) {
    return doc;
  }
  if (Array.isArray(doc)) {
    let copy: any[] | null = null;
    for (let i = 0; i < doc.length; i++) {
      const item = doc[i];
      const next = normalizeBsonLongs(item);
      if (copy) {
        copy.push(next);
      } else if (next !== item) {
        copy = doc.slice(0, i);
        copy.push(next);
      }
    }
    return copy ?? doc;
  }
  const proto = Object.getPrototypeOf(doc);
  if (proto !== Object.prototype && proto !== null) {
    return doc;
  }
  const keys = Object.keys(doc);
  let copy: Record<string, any> | null = null;
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i]!;
    const value = doc[key];
    const next = normalizeBsonLongs(value);
    if (copy) {
      copy[key] = next;
    } else if (next !== value) {
      copy = {};
      for (let j = 0; j < i; j++) {
        const prevKey = keys[j]!;
        copy[prevKey] = doc[prevKey];
      }
      copy[key] = next;
    }
  }
  return copy ?? doc;
}

export function normalizeMongoDocument(doc: any): any {
  if (!doc || typeof doc !== 'object') {
    return doc;
  }

  if (isMongoObjectId(doc)) {
    return doc.toString();
  }

  if (isBsonLong(doc)) {
    return doc.toString();
  }

  if (doc instanceof Date) {
    return doc.toISOString();
  }

  if (Array.isArray(doc)) {
    return doc.map((item) => normalizeMongoDocument(item));
  }

  if (
    'buffer' in doc &&
    doc.buffer &&
    typeof doc.buffer === 'object' &&
    Object.keys(doc.buffer).length === 12
  ) {
    try {
      const bufferObj = doc.buffer as Record<string, number>;
      const bufferArray = Object.entries(bufferObj)
        .sort(([a], [b]) => parseInt(a) - parseInt(b))
        .map(([, value]) => value);
      const ObjectIdCtor = getMongoObjectIdCtor();
      const objectId = new ObjectIdCtor(Buffer.from(bufferArray));
      return objectId.toString();
    } catch {}
  }

  const normalized: any = {};
  for (const [key, value] of Object.entries(doc)) {
    if (isMongoObjectId(value)) {
      normalized[key] = value.toString();
    } else if (value instanceof Date) {
      normalized[key] = value.toISOString();
    } else if (
      value &&
      typeof value === 'object' &&
      !(value instanceof Buffer)
    ) {
      if (
        'buffer' in value &&
        value.buffer &&
        typeof value.buffer === 'object' &&
        Object.keys(value.buffer).length === 12
      ) {
        try {
          const bufferObj = value.buffer as Record<string, number>;
          const bufferArray = Object.entries(bufferObj)
            .sort(([a], [b]) => parseInt(a) - parseInt(b))
            .map(([, value]) => value);
          const ObjectIdCtor = getMongoObjectIdCtor();
          const objectId = new ObjectIdCtor(Buffer.from(bufferArray));
          normalized[key] = objectId.toString();
        } catch {
          normalized[key] = normalizeMongoDocument(value);
        }
      } else {
        normalized[key] = normalizeMongoDocument(value);
      }
    } else {
      normalized[key] = value;
    }
  }

  return normalized;
}
