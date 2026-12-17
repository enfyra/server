import type { Knex } from 'knex';

const SERIALIZED_CLIENT = Symbol('enfyraSerializedTrxClient');
const connectionQueues = new WeakMap<object, Promise<unknown>>();

interface SerializableTrxClient {
  transacting?: boolean;
  _query?: (conn: unknown, obj: unknown) => Promise<unknown>;
  [SERIALIZED_CLIENT]?: boolean;
}

function enqueueOnConnection(
  conn: object,
  run: () => Promise<unknown>,
): Promise<unknown> {
  const prev = connectionQueues.get(conn);
  let next: Promise<unknown>;
  if (!prev) {
    try {
      next = Promise.resolve(run());
    } catch (error) {
      next = Promise.reject(error);
    }
  } else {
    next = prev.then(run, run);
  }
  const cleanup = () => {
    if (connectionQueues.get(conn) === tail) {
      connectionQueues.delete(conn);
    }
  };
  const tail = next.then(cleanup, cleanup);
  connectionQueues.set(conn, tail);
  return next;
}

export function serializeTransactionClient<T extends Knex.Transaction>(
  trx: T,
): T {
  const client = (
    trx as unknown as {
      client?: SerializableTrxClient;
    }
  )?.client;
  if (
    !client ||
    client.transacting !== true ||
    typeof client._query !== 'function' ||
    client[SERIALIZED_CLIENT]
  ) {
    return trx;
  }
  const origQuery = client._query.bind(client);
  client._query = function (conn: unknown, obj: unknown) {
    if (!conn || typeof conn !== 'object') {
      return origQuery(conn, obj);
    }
    return enqueueOnConnection(conn, () => origQuery(conn, obj));
  };
  client[SERIALIZED_CLIENT] = true;
  return trx;
}
