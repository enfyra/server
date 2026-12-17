import type { Knex } from 'knex';

let savepointSeq = 0;

export async function runWithOptionalPgSavepoint<T>(
  knex: Knex,
  fn: () => Promise<T>,
): Promise<T> {
  const client = String(
    (knex as any)?.client?.config?.client ?? '',
  ).toLowerCase();
  const isPg = client.includes('pg') || client.includes('postgres');
  const isTx = Boolean((knex as any)?.client?.transacting);
  if (!isPg || !isTx || typeof (knex as any)?.raw !== 'function') {
    return await fn();
  }

  const sp = `enfyra_sp_${++savepointSeq}`;
  await knex.raw(`SAVEPOINT ${sp}`);
  try {
    const result = await fn();
    await knex.raw(`RELEASE SAVEPOINT ${sp}`);
    return result;
  } catch (error) {
    try {
      await knex.raw(`ROLLBACK TO SAVEPOINT ${sp}`);
      await knex.raw(`RELEASE SAVEPOINT ${sp}`);
    } catch {
      // Preserve the original failure if the outer transaction or connection died.
    }
    throw error;
  }
}
