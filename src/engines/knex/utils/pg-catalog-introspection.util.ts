import type { Knex } from 'knex';
import type {
  PgForeignKeyInfo,
  PgPrimaryKeyColumnInfo,
} from '../types/pg-catalog-introspection.types';

export async function readPgForeignKeys(
  knex: Knex,
  tableName: string,
): Promise<PgForeignKeyInfo[]> {
  const result = await knex.raw(
    `SELECT con.conname AS "constraintName",
            a.attname AS "columnName",
            ref_cls.relname AS "targetTable",
            ref_a.attname AS "targetColumn",
            CASE con.confdeltype
              WHEN 'a' THEN 'NO ACTION'
              WHEN 'r' THEN 'RESTRICT'
              WHEN 'c' THEN 'CASCADE'
              WHEN 'n' THEN 'SET NULL'
              WHEN 'd' THEN 'SET DEFAULT'
            END AS "onDelete",
            CASE con.confupdtype
              WHEN 'a' THEN 'NO ACTION'
              WHEN 'r' THEN 'RESTRICT'
              WHEN 'c' THEN 'CASCADE'
              WHEN 'n' THEN 'SET NULL'
              WHEN 'd' THEN 'SET DEFAULT'
            END AS "onUpdate"
     FROM pg_constraint con
     JOIN pg_class cls ON cls.oid = con.conrelid
     JOIN pg_namespace nsp ON nsp.oid = cls.relnamespace
     JOIN pg_class ref_cls ON ref_cls.oid = con.confrelid
     JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS u(attnum, ref_attnum, ord) ON true
     JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
     JOIN pg_attribute ref_a ON ref_a.attrelid = con.confrelid AND ref_a.attnum = u.ref_attnum
     WHERE nsp.nspname = current_schema()
       AND cls.relname = ?
       AND con.contype = 'f'
     ORDER BY con.conname, u.ord`,
    [tableName],
  );
  return (result.rows ?? []) as PgForeignKeyInfo[];
}

export async function readPgPrimaryKeyColumns(
  knex: Knex,
  tableName: string,
): Promise<PgPrimaryKeyColumnInfo[]> {
  const result = await knex.raw(
    `SELECT con.conname AS "constraintName",
            a.attname AS "columnName"
     FROM pg_constraint con
     JOIN pg_class cls ON cls.oid = con.conrelid
     JOIN pg_namespace nsp ON nsp.oid = cls.relnamespace
     JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord) ON true
     JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
     WHERE nsp.nspname = current_schema()
       AND cls.relname = ?
       AND con.contype = 'p'
     ORDER BY u.ord`,
    [tableName],
  );
  return (result.rows ?? []) as PgPrimaryKeyColumnInfo[];
}

export async function findPgForeignKeyConstraintNames(
  knex: Knex,
  tableName: string,
  columnName: string,
): Promise<string[]> {
  const result = await knex.raw(
    `SELECT con.conname AS "constraintName"
     FROM pg_constraint con
     JOIN pg_class cls ON cls.oid = con.conrelid
     JOIN pg_namespace nsp ON nsp.oid = cls.relnamespace
     JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord) ON true
     JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
     WHERE nsp.nspname = current_schema()
       AND cls.relname = ?
       AND a.attname = ?
       AND con.contype = 'f'
     ORDER BY con.conname`,
    [tableName, columnName],
  );
  const seen = new Set<string>();
  const names: string[] = [];
  for (const row of result.rows ?? []) {
    const name = row?.constraintName;
    if (name && !seen.has(name)) {
      seen.add(name);
      names.push(name);
    }
  }
  return names;
}

export async function findPgForeignKeyConstraintName(
  knex: Knex,
  tableName: string,
  columnName: string,
): Promise<string | null> {
  const names = await findPgForeignKeyConstraintNames(
    knex,
    tableName,
    columnName,
  );
  return names[0] ?? null;
}
