import { describe, expect, it, vi } from 'vitest';
import type { Knex } from 'knex';
import {
  findPgForeignKeyConstraintName,
  readPgForeignKeys,
  readPgPrimaryKeyColumns,
} from '../../src/engines/knex/utils/pg-catalog-introspection.util';

describe('pg-catalog-introspection.util', () => {
  it('reads foreign keys from pg_constraint instead of information_schema', async () => {
    const rows = [
      {
        constraintName: 'enfyra_route_handler_routeId_foreign',
        columnName: 'routeId',
        targetTable: 'enfyra_route',
        targetColumn: 'id',
        onDelete: 'CASCADE',
        onUpdate: 'CASCADE',
      },
    ];
    const raw = vi.fn().mockResolvedValue({ rows });

    const actual = await readPgForeignKeys(
      { raw } as unknown as Knex,
      'enfyra_route_handler',
    );

    expect(actual).toEqual(rows);
    expect(raw).toHaveBeenCalledTimes(1);
    const [sql, bindings] = raw.mock.calls[0];
    expect(sql).toContain('FROM pg_constraint con');
    expect(sql).toContain("AND con.contype = 'f'");
    expect(sql).not.toContain('information_schema');
    expect(bindings).toEqual(['enfyra_route_handler']);

    raw.mockResolvedValueOnce({});
    await expect(
      readPgForeignKeys({ raw } as unknown as Knex, 'empty_table'),
    ).resolves.toEqual([]);
  });

  it('reads primary key columns in ordinal order from pg_constraint', async () => {
    const rows = [{ constraintName: 'enfyra_table_pkey', columnName: 'id' }];
    const raw = vi.fn().mockResolvedValue({ rows });

    const actual = await readPgPrimaryKeyColumns(
      { raw } as unknown as Knex,
      'enfyra_table',
    );

    expect(actual).toEqual(rows);
    const [sql, bindings] = raw.mock.calls[0];
    expect(sql).toContain('FROM pg_constraint con');
    expect(sql).toContain("AND con.contype = 'p'");
    expect(sql).toContain('ORDER BY u.ord');
    expect(sql).not.toContain('information_schema');
    expect(bindings).toEqual(['enfyra_table']);
  });

  it('finds foreign key constraint name by table and column from pg_constraint', async () => {
    const raw = vi
      .fn()
      .mockResolvedValueOnce({
        rows: [{ constraintName: 'enfyra_route_handler_routeId_foreign' }],
      })
      .mockResolvedValueOnce({ rows: [] });

    await expect(
      findPgForeignKeyConstraintName(
        { raw } as unknown as Knex,
        'enfyra_route_handler',
        'routeId',
      ),
    ).resolves.toBe('enfyra_route_handler_routeId_foreign');

    const [sql, bindings] = raw.mock.calls[0];
    expect(sql).toContain('FROM pg_constraint con');
    expect(sql).toContain('AND a.attname = ?');
    expect(sql).toContain("AND con.contype = 'f'");
    expect(sql).not.toContain('information_schema');
    expect(bindings).toEqual(['enfyra_route_handler', 'routeId']);

    await expect(
      findPgForeignKeyConstraintName(
        { raw } as unknown as Knex,
        'enfyra_route_handler',
        'missingCol',
      ),
    ).resolves.toBeNull();
  });
});
