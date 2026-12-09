import type {
  Long as MongoLong,
  MongoClient as MongoDriverClient,
  ObjectId as MongoObjectId,
} from 'mongodb';

type MongoDriver = typeof import('mongodb');
type ObjectIdConstructor = MongoDriver['ObjectId'];
type LongConstructor = MongoDriver['Long'];
type MongoClientConstructor = MongoDriver['MongoClient'];

let cachedMongoDriver: MongoDriver | null = null;

export function getMongoDriver(): MongoDriver {
  if (!cachedMongoDriver) {
    cachedMongoDriver = require('mongodb') as MongoDriver;
  }
  return cachedMongoDriver;
}

export function getMongoObjectIdCtor(): ObjectIdConstructor {
  return getMongoDriver().ObjectId;
}

export function isMongoObjectId(value: unknown): value is MongoObjectId {
  if (typeof value !== 'object' || value === null) return false;
  const tag = (value as { _bsontype?: unknown })._bsontype;
  return tag === 'ObjectId' || tag === 'ObjectID';
}

export function isMongoLong(value: unknown): value is MongoLong {
  return (
    typeof value === 'object' &&
    value !== null &&
    (value as { _bsontype?: unknown })._bsontype === 'Long'
  );
}

export type ObjectId = MongoObjectId;
export const ObjectId: ObjectIdConstructor = new Proxy(
  function LazyObjectId() {} as unknown as ObjectIdConstructor,
  {
    construct(_target, args) {
      return new (getMongoDriver().ObjectId)(
        ...(args as ConstructorParameters<ObjectIdConstructor>),
      );
    },
    get(_target, prop) {
      if (prop === Symbol.hasInstance) {
        return (value: unknown) => isMongoObjectId(value);
      }
      const ctor = getMongoDriver().ObjectId;
      return Reflect.get(ctor, prop, ctor);
    },
  },
);

export type Long = MongoLong;
export const Long: LongConstructor = new Proxy(
  function LazyLong() {} as unknown as LongConstructor,
  {
    construct(_target, args) {
      return new (getMongoDriver().Long)(
        ...(args as ConstructorParameters<LongConstructor>),
      );
    },
    get(_target, prop) {
      if (prop === Symbol.hasInstance) {
        return (value: unknown) => isMongoLong(value);
      }
      if (prop === 'isLong') {
        return (value: unknown) => isMongoLong(value);
      }
      const ctor = getMongoDriver().Long;
      return Reflect.get(ctor, prop, ctor);
    },
  },
);

export type MongoClient = MongoDriverClient;
export const MongoClient: MongoClientConstructor = new Proxy(
  function LazyMongoClient() {} as unknown as MongoClientConstructor,
  {
    construct(_target, args) {
      return new (getMongoDriver().MongoClient)(
        ...(args as ConstructorParameters<MongoClientConstructor>),
      );
    },
    get(_target, prop) {
      if (prop === Symbol.hasInstance) {
        return (value: unknown) => value instanceof getMongoDriver().MongoClient;
      }
      const ctor = getMongoDriver().MongoClient;
      return Reflect.get(ctor, prop, ctor);
    },
  },
);
