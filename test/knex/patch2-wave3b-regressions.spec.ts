import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Knex } from 'knex';
import type { KnexTableSchema } from '../../src/shared/types/database-init.types';
import {
  findPgForeignKeyConstraintName,
  findPgForeignKeyConstraintNames,
} from '../../src/engines/knex/utils/pg-catalog-introspection.util';
import { addForeignKeys } from '../../src/engines/knex/utils/provision/foreign-keys';
import { compareSchemas } from '../../src/engines/knex/utils/provision/schema-comparison';
import { syncTable } from '../../src/engines/knex/utils/provision/sync-table';
import { buildTableSchema } from '../../src/engines/knex/utils/provision/table-builder';
import { getPrimaryKeyTypeForTable } from '../../src/engines/knex/utils/migration/pk-type.util';
import {
  getAllForeignKeyConstraintsReferencingTableQuery,
  getForeignKeyConstraintsQuery,
} from '../../src/engines/knex/utils/migration/sql-dialect';
import { dropForeignKeyIfExists } from '../../src/engines/knex/utils/migration/foreign-key-operations';
import {
  generateRollbackSQL,
  generateSQLFromDiff,
} from '../../src/engines/knex/utils/migration/sql-diff-generator';
import { splitSqlStatements } from '../../src/engines/knex/utils/migration/sql-statement-splitter.util';
import { analyzeRelationChanges } from '../../src/engines/knex/utils/migration/relation-changes';
import { RuntimeSchemaPhysicalPlannerService } from '../../src/modules/table-management/services/runtime-schema-physical-planner.service';
import { SqlTableDeleteService } from '../../src/modules/table-management/services/sql-table-delete.service';
import { SqlSchemaHealingService } from '../../src/engines/bootstrap/services/schema-healing/sql-schema-healing.service';
import { SnapshotTargetVerifierService } from '../../src/engines/bootstrap/services/snapshot-target-verifier.service';

afterEach(() => {
  vi.restoreAllMocks();
});

describe('Wave 3B regressions (S1#3, S1#5, S1#6, S1#7, S1#8, S1#10)', () => {
  describe('S1#3: FK deduplication, ordered listing, and safe drop', () => {
    it('findPgForeignKeyConstraintNames returns all ordered names and single helper returns first', async () => {
      const raw = vi.fn().mockResolvedValue({
        rows: [
          { constraintName: 'fk_alpha' },
          { constraintName: 'fk_beta' },
          { constraintName: 'fk_alpha' },
        ],
      });
      const knex = { raw } as unknown as Knex;

      const all = await findPgForeignKeyConstraintNames(
        knex,
        'enfyra_route_handler',
        'routeId',
      );
      const first = await findPgForeignKeyConstraintName(
        knex,
        'enfyra_route_handler',
        'routeId',
      );

      expect(all).toEqual(['fk_alpha', 'fk_beta']);
      expect(first).toBe('fk_alpha');
      const [sql] = raw.mock.calls[0]!;
      expect(sql).toContain('ORDER BY con.conname');
      expect(sql).not.toContain('LIMIT 1');
    });

    it('addForeignKeys skips when (table, column, targetTable, targetColumn) signature matches even under legacy constraint name on PG & MySQL', async () => {
      vi.spyOn(console, 'log').mockImplementation(() => undefined);

      const rel = {
        propertyName: 'route',
        type: 'many-to-one',
        targetTable: 'enfyra_route',
        foreignKeyColumn: 'routeId',
        isNullable: false,
        onDelete: 'CASCADE',
      };
      const schemas: KnexTableSchema[] = [
        {
          tableName: 'enfyra_route_handler',
          definition: {
            name: 'enfyra_route_handler',
            columns: [{ name: 'id', type: 'integer', isPrimary: true }],
            relations: [rel, rel],
          },
          junctionTables: [],
        },
      ];

      const pgKnex = {
        client: { config: { client: 'pg' } },
        raw: vi.fn().mockResolvedValue({
          rows: [
            {
              name: 'route_handler_definition_routeId_foreign',
              tableName: 'enfyra_route_handler',
              columnName: 'routeId',
              targetTable: 'enfyra_route',
              targetColumn: 'id',
            },
          ],
        }),
        schema: {
          hasColumn: vi.fn().mockResolvedValue(true),
          alterTable: vi.fn(),
        },
      } as unknown as Knex;

      await addForeignKeys(pgKnex, schemas, 'postgres');
      expect(pgKnex.schema.alterTable).not.toHaveBeenCalled();

      const mysqlKnex = {
        client: { config: { client: 'mysql2' } },
        raw: vi.fn().mockResolvedValue([
          [
            {
              name: 'route_handler_definition_routeId_foreign',
              tableName: 'enfyra_route_handler',
              columnName: 'routeId',
              targetTable: 'enfyra_route',
              targetColumn: 'id',
            },
          ],
        ]),
        schema: {
          hasColumn: vi.fn().mockResolvedValue(true),
          alterTable: vi.fn(),
        },
      } as unknown as Knex;

      await addForeignKeys(mysqlKnex, schemas, 'mysql');
      expect(mysqlKnex.schema.alterTable).not.toHaveBeenCalled();
    });

    it('SqlTableDeleteService drops all duplicate FKs before dropping each unique column once and scopes PG to current_schema()', async () => {
      const events: string[] = [];
      let executedPgSelect = '';
      const tableQuery = {
        where: vi.fn(() => tableQuery),
        first: vi.fn().mockResolvedValue({ id: 7, name: 'parent_tbl' }),
        delete: vi.fn(() => events.push('metadata-table')),
      };
      const relationQuery = {
        where: vi.fn(() => relationQuery),
        orWhere: vi.fn(() => relationQuery),
        select: vi.fn().mockResolvedValue([]),
        delete: vi.fn(() => events.push('metadata-relation')),
      };
      const trx = Object.assign(
        (table: string) =>
          table === 'enfyra_table' ? tableQuery : relationQuery,
        {
          raw: vi.fn(async (sql: string) => {
            if (sql.includes('pg_constraint')) {
              executedPgSelect = sql;
              return {
                rows: [
                  {
                    table_name: 'child_tbl',
                    constraint_name: 'fk_child_dup1',
                    column_name: 'parentId',
                  },
                  {
                    table_name: 'child_tbl',
                    constraint_name: 'fk_child_dup2',
                    column_name: 'parentId',
                  },
                ],
              };
            }
            events.push(`raw:${sql}`);
            return { rows: [] };
          }),
          schema: {
            alterTable: vi.fn(async (tbl, cb) => {
              cb({
                dropColumn: vi.fn((col: string) =>
                  events.push(`drop-col:${tbl}.${col}`),
                ),
              });
            }),
          },
          isCompleted: vi.fn().mockReturnValue(false),
          rollback: vi.fn().mockResolvedValue(undefined),
        },
      );

      const service = new SqlTableDeleteService({
        queryBuilderService: {
          getKnex: () => ({ transaction: async (cb: any) => cb(trx) }),
          getDatabaseType: () => 'postgres',
        },
        sqlSchemaMigrationService: {
          dropTable: vi.fn(async () => events.push('drop-table')),
        },
        metadataCacheService: {},
        runtimeRegistryService: {},
        loggingService: { error: vi.fn() },
        schemaMigrationLockService: {},
        policyService: {
          checkSchemaMigration: vi.fn().mockResolvedValue({ allow: true }),
        },
        tableManagementValidationService: {},
        sqlTableMetadataBuilderService: {},
        sqlTableMetadataWriterService: {},
      } as any);
      vi.spyOn(service as any, 'runWithSchemaLock').mockImplementation(
        async (_ctx, cb: any) => cb(),
      );

      await service.delete(7);

      expect(executedPgSelect).toContain('current_schema()');
      expect(events).toEqual([
        'raw:ALTER TABLE "child_tbl" DROP CONSTRAINT "fk_child_dup1"',
        'raw:ALTER TABLE "child_tbl" DROP CONSTRAINT "fk_child_dup2"',
        'drop-col:child_tbl.parentId',
        'drop-table',
        'metadata-relation',
        'metadata-table',
      ]);
    });

    it('repairSqlDuplicateForeignKeys drops stale duplicate FKs, keeps matching contract, updates relation hint, and skips metadata when healthy', async () => {
      const relationUpdateWhere = vi.fn().mockReturnThis();
      const relationUpdate = vi.fn().mockResolvedValue(1);
      const relationQuery: any = {
        leftJoin: vi.fn().mockReturnThis(),
        select: vi.fn().mockResolvedValue([
          {
            id: 42,
            sourceTableName: 'enfyra_route_handler',
            propertyName: 'route',
            type: 'many-to-one',
            mappedById: null,
            foreignKeyColumn: 'routeId',
            constraintName: 'legacy_dup_fk',
            onDelete: 'CASCADE',
          },
        ]),
        where: relationUpdateWhere,
        update: relationUpdate,
      };
      const raw = vi.fn(async (sql: string) => {
        if (sql.includes('FROM pg_constraint')) {
          return {
            rows: [
              {
                tableName: 'enfyra_route_handler',
                constraintName: 'enfyra_route_handler_routeId_foreign',
                columnName: 'routeId',
                targetTable: 'enfyra_route',
                targetColumn: 'id',
                onDelete: 'CASCADE',
              },
              {
                tableName: 'enfyra_route_handler',
                constraintName: 'legacy_dup_fk',
                columnName: 'routeId',
                targetTable: 'enfyra_route',
                targetColumn: 'id',
                onDelete: 'SET NULL',
              },
            ],
          };
        }
        return { rows: [] };
      });
      const knex: any = Object.assign(() => relationQuery, {
        raw,
        schema: { hasTable: vi.fn().mockResolvedValue(true) },
      });
      const healing = new SqlSchemaHealingService({
        queryBuilderService: {
          getKnex: () => knex,
          getDatabaseType: () => 'postgres',
        } as any,
        metadataCacheService: {} as any,
        systemCoreTableResolver: {
          getNames: vi.fn().mockResolvedValue({
            table: 'enfyra_table',
            column: 'enfyra_column',
            relation: 'enfyra_relation',
          }),
        } as any,
        log: vi.fn(),
        warn: vi.fn(),
      });

      const dropped = await healing.repairSqlDuplicateForeignKeys();
      expect(dropped).toBe(1);
      expect(raw).toHaveBeenCalledWith(
        'ALTER TABLE "enfyra_route_handler" DROP CONSTRAINT "legacy_dup_fk"',
      );
      expect(relationUpdateWhere).toHaveBeenCalledWith({ id: 42 });
      expect(relationUpdate).toHaveBeenCalledWith({
        constraintName: 'enfyra_route_handler_routeId_foreign',
      });

      const healthyKnex: any = {
        raw: vi.fn().mockResolvedValue({
          rows: [
            {
              tableName: 'enfyra_route_handler',
              constraintName: 'enfyra_route_handler_routeId_foreign',
              columnName: 'routeId',
              targetTable: 'enfyra_route',
              targetColumn: 'id',
              onDelete: 'CASCADE',
            },
          ],
        }),
        schema: { hasTable: vi.fn() },
      };
      const healthyHealing = new SqlSchemaHealingService({
        queryBuilderService: {
          getKnex: () => healthyKnex,
          getDatabaseType: () => 'postgres',
        } as any,
        metadataCacheService: {} as any,
        systemCoreTableResolver: { getNames: vi.fn() } as any,
        log: vi.fn(),
        warn: vi.fn(),
      });
      await expect(healthyHealing.repairSqlDuplicateForeignKeys()).resolves.toBe(
        0,
      );
      expect(healthyKnex.schema.hasTable).not.toHaveBeenCalled();
    });

    it('SnapshotTargetVerifierService rejects duplicate physical FK and junction FK constraints', async () => {
      const service = new SnapshotTargetVerifierService({
        queryBuilderService: {
          isMongoDb: () => false,
          getKnex: () =>
            ({
              client: { config: { client: 'pg' } },
              raw: vi.fn().mockResolvedValue({
                rows: [
                  {
                    constraintName: 'fk_dup_1',
                    columnName: 'authorId',
                    targetTable: 'users',
                    targetColumn: 'id',
                    onDelete: 'SET NULL',
                    onUpdate: 'CASCADE',
                  },
                  {
                    constraintName: 'fk_dup_2',
                    columnName: 'authorId',
                    targetTable: 'users',
                    targetColumn: 'id',
                    onDelete: 'SET NULL',
                    onUpdate: 'CASCADE',
                  },
                ],
              }),
              schema: { hasTable: vi.fn().mockResolvedValue(true) },
            }) as unknown as Knex,
        } as any,
        metadataMigrationService: {} as any,
        dataMigrationService: {} as any,
      });

      const errors: string[] = [];
      await (service as any).collectSqlForeignKeyErrors(
        (service as any).queryBuilderService.getKnex(),
        'posts',
        {
          relations: [
            {
              propertyName: 'author',
              type: 'many-to-one',
              targetTable: 'users',
              isNullable: true,
            },
          ],
        },
        [{ name: 'authorId', isNullable: true }],
        errors,
      );
      expect(errors).toEqual([
        'physical foreign key posts.authorId has duplicate constraints (fk_dup_1, fk_dup_2)',
      ]);

      const junctionErrors: string[] = [];
      await (service as any).collectSqlJunctionErrors(
        {
          client: { config: { client: 'pg' } },
          schema: {
            hasTable: vi.fn().mockResolvedValue(true),
            hasColumn: vi.fn().mockResolvedValue(true),
          },
          raw: vi
            .fn()
            .mockResolvedValueOnce({
              rows: [
                { constraintName: 'pk', columnName: 'sourceId' },
                { constraintName: 'pk', columnName: 'targetId' },
              ],
            })
            .mockResolvedValueOnce({
              rows: [
                {
                  constraintName: 'j_src_1',
                  columnName: 'sourceId',
                  targetTable: 'posts',
                  targetColumn: 'id',
                  onDelete: 'CASCADE',
                },
                {
                  constraintName: 'j_src_2',
                  columnName: 'sourceId',
                  targetTable: 'posts',
                  targetColumn: 'id',
                  onDelete: 'CASCADE',
                },
                {
                  constraintName: 'j_tgt_1',
                  columnName: 'targetId',
                  targetTable: 'tags',
                  targetColumn: 'id',
                  onDelete: 'CASCADE',
                },
              ],
            }),
        } as unknown as Knex,
        {
          posts: {
            name: 'posts',
            relations: [
              {
                propertyName: 'tags',
                type: 'many-to-many',
                targetTable: 'tags',
              },
            ],
          },
        },
        junctionErrors,
      );
      expect(
        junctionErrors.some((msg) => msg.includes('has duplicate constraints (j_src_1, j_src_2)')),
      ).toBe(true);
    });

    it('dropForeignKeyIfExists and generateSQLFromDiff drop all duplicate FK constraints on a column', async () => {
      const droppedSql: string[] = [];
      const knex: any = {
        client: { config: { client: 'pg' } },
        raw: vi.fn().mockResolvedValue({
          rows: [
            { constraint_name: 'fk_one' },
            { constraint_name: 'fk_two' },
          ],
        }),
        transaction: vi.fn(async (cb: any) =>
          cb({
            raw: vi.fn(async (sql: string) => {
              droppedSql.push(sql);
              return { rows: [] };
            }),
          }),
        ),
      };

      await dropForeignKeyIfExists(knex, 'posts', 'authorId', 'postgres');
      expect(droppedSql).toEqual([
        'ALTER TABLE "posts" DROP CONSTRAINT "fk_one"',
        'ALTER TABLE "posts" DROP CONSTRAINT "fk_two"',
      ]);

      const diffStmts = await generateSQLFromDiff(
        knex,
        'posts',
        {
          columns: {
            delete: [{ name: 'authorId', isForeignKey: true }],
          },
        },
        'postgres',
      );
      expect(diffStmts).toContain(
        'ALTER TABLE "posts" DROP CONSTRAINT "fk_one"',
      );
      expect(diffStmts).toContain(
        'ALTER TABLE "posts" DROP CONSTRAINT "fk_two"',
      );
    });
  });

  describe('S1#5: pk-type tableId join & PG savepoint protection', () => {
    it('joins enfyra_column.tableId and wraps failing PG tx lookup in a savepoint', async () => {
      const rawCalls: string[] = [];
      const join = vi.fn().mockReturnThis();
      const queryBuilder: any = {
        join,
        where: vi.fn().mockReturnThis(),
        select: vi.fn().mockReturnThis(),
        first: vi.fn().mockRejectedValue(new Error('column lookup failed')),
      };
      const knex: any = Object.assign(() => queryBuilder, {
        client: { config: { client: 'pg' }, transacting: true },
        raw: vi.fn(async (sql: string) => {
          rawCalls.push(sql);
          return { rows: [] };
        }),
      });

      const pkType = await getPrimaryKeyTypeForTable(knex, 'enfyra_user');

      expect(pkType).toBe('int');
      expect(join).toHaveBeenCalledWith(
        'enfyra_table',
        'enfyra_column.tableId',
        '=',
        'enfyra_table.id',
      );
      expect(rawCalls[0]).toMatch(/^SAVEPOINT enfyra_sp_\d+$/);
      expect(rawCalls[1]).toMatch(/^ROLLBACK TO SAVEPOINT enfyra_sp_\d+$/);
      expect(rawCalls[2]).toMatch(/^RELEASE SAVEPOINT enfyra_sp_\d+$/);
    });
  });

  describe('S1#6: schema-comparison inverse O2O/M2M & syncTable onDelete', () => {
    beforeEach(() => {
      vi.spyOn(console, 'log').mockImplementation(() => undefined);
    });

    it('compareSchemas ignores inverse one-to-one and does not emit many-to-many relationsToAdd', () => {
      const snapshot: KnexTableSchema = {
        tableName: 'enfyra_menu',
        definition: {
          name: 'enfyra_menu',
          columns: [{ name: 'id', type: 'integer', isPrimary: true }],
          relations: [
            {
              propertyName: 'defaultSetting',
              type: 'one-to-one',
              targetTable: 'enfyra_setting',
              mappedBy: 'defaultPage',
            } as any,
            {
              propertyName: 'roles',
              type: 'many-to-many',
              targetTable: 'enfyra_role',
            } as any,
          ],
        },
        junctionTables: [],
      };
      const diff = compareSchemas(
        snapshot,
        {
          columns: [{ name: 'id', type: 'integer', isNullable: false, defaultValue: null }],
          foreignKeys: [],
          uniques: [],
          indexes: [
            { name: 'idx_created', columns: ['createdAt', 'id'] },
            { name: 'idx_updated', columns: ['updatedAt', 'id'] },
          ],
        },
        'pg',
      );

      expect(diff.relationsToAdd).toEqual([]);
      expect(diff.relationsToRemove).toEqual([]);
    });

    it('syncTable still syncs onDelete changes when column/index diff is empty and drops all duplicate FKs', async () => {
      const rawCalls: Array<{ sql: string; bindings?: any[] }> = [];
      const tableUpdate = vi.fn().mockReturnThis();
      const relationUpdate = vi.fn();
      const foreignChain = {
        references: vi.fn().mockReturnThis(),
        inTable: vi.fn().mockReturnThis(),
        onDelete: vi.fn().mockReturnThis(),
        onUpdate: vi.fn().mockReturnThis(),
      };
      const knex: any = Object.assign(
        (tableName: string) => {
          if (tableName === 'enfyra_table') {
            return {
              where: vi.fn().mockReturnThis(),
              first: vi.fn().mockResolvedValue({ id: 9, name: 'posts' }),
            };
          }
          if (tableName === 'enfyra_relation') {
            return {
              where: vi.fn().mockReturnThis(),
              select: vi.fn().mockResolvedValue([
                {
                  id: 55,
                  propertyName: 'author',
                  type: 'many-to-one',
                  onDelete: 'SET NULL',
                },
              ]),
              update: relationUpdate,
            };
          }
          return { where: tableUpdate };
        },
        {
          client: { config: { client: 'pg' } },
          schema: {
            hasColumn: vi.fn().mockResolvedValue(true),
            alterTable: vi.fn(async (_tbl: string, cb: any) => {
              cb({ foreign: vi.fn(() => foreignChain) });
            }),
          },
          raw: vi.fn(async (sql: string, bindings?: any[]) => {
            rawCalls.push({ sql, bindings });
            if (sql.includes('information_schema.columns')) {
              return {
                rows: [
                  {
                    name: 'authorId',
                    type: 'integer',
                    isNullable: 'YES',
                    defaultValue: null,
                    enum_values: null,
                  },
                ],
              };
            }
            if (sql.includes('FROM pg_constraint con') && sql.includes('targetColumn')) {
              return {
                rows: [
                  {
                    constraintName: 'fk_posts_author_old_1',
                    columnName: 'authorId',
                    targetColumn: 'id',
                    targetTable: 'users',
                    onDelete: 'SET NULL',
                    onUpdate: 'CASCADE',
                  },
                ],
              };
            }
            if (sql.includes('FROM pg_constraint con') && sql.includes('AND a.attname = ?')) {
              return {
                rows: [
                  { constraintName: 'fk_posts_author_old_1' },
                  { constraintName: 'fk_posts_author_old_2' },
                ],
              };
            }
            if (sql.includes('FROM pg_class t')) {
              return {
                rows: [
                  { index_name: 'idx_posts_authorId', is_unique: false, columns: ['authorId', 'id'] },
                  { index_name: 'idx_posts_createdAt', is_unique: false, columns: ['createdAt', 'id'] },
                  { index_name: 'idx_posts_updatedAt', is_unique: false, columns: ['updatedAt', 'id'] },
                ],
              };
            }
            return { rows: [] };
          }),
        },
      );

      const schema: KnexTableSchema = {
        tableName: 'posts',
        definition: {
          name: 'posts',
          columns: [{ name: 'id', type: 'integer', isPrimary: true }],
          relations: [
            {
              propertyName: 'author',
              type: 'many-to-one',
              targetTable: 'users',
              isNullable: true,
              onDelete: 'CASCADE',
            },
          ],
        },
        junctionTables: [],
      };

      await syncTable(knex, schema, [schema]);

      expect(
        rawCalls.some((c) =>
          c.sql.includes('DROP CONSTRAINT "fk_posts_author_old_1"'),
        ),
      ).toBe(true);
      expect(
        rawCalls.some((c) =>
          c.sql.includes('DROP CONSTRAINT "fk_posts_author_old_2"'),
        ),
      ).toBe(true);
      expect(foreignChain.onDelete).toHaveBeenCalledWith('CASCADE');
      expect(
        rawCalls.some(
          (c) =>
            c.sql.includes('UPDATE ?? SET ?? = ?') &&
            c.bindings?.[2] === 'CASCADE',
        ),
      ).toBe(true);
    });
  });

  describe('S1#7: current_schema() & normalized client detection', () => {
    it('SQL dialect FK queries use current_schema() and ORDER BY', () => {
      const fkQuery = getForeignKeyConstraintsQuery('posts', 'authorId', 'postgres');
      const refQuery = getAllForeignKeyConstraintsReferencingTableQuery('users', 'postgres');

      expect(fkQuery.query).toContain('current_schema()');
      expect(fkQuery.query).toContain('ORDER BY con.conname');
      expect(refQuery.query).toContain('current_schema()');
      expect(refQuery.query).toContain('ORDER BY rel.relname, con.conname');
    });

    it('analyzeRelationChanges runs physical column check for pg using current_schema() and mysql2, skipping pending deletes', async () => {
      const raw = vi.fn().mockResolvedValue({ rows: [{ column_name: 'authorId' }] });
      const knex = {
        client: { config: { client: 'pg' } },
        raw,
      } as unknown as Knex;
      const diff: any = { columns: { create: [], delete: [] }, relations: {} };

      await expect(
        analyzeRelationChanges(
          knex,
          [],
          [
            {
              propertyName: 'author',
              type: 'many-to-one',
              targetTable: 'users',
            },
          ],
          diff,
          'posts',
          [],
          [],
        ),
      ).rejects.toThrow(/already exists in physical database/);

      expect(raw.mock.calls[0]![0]).toContain('current_schema()');

      const rawMysql = vi.fn().mockResolvedValue([[]]);
      const mysqlKnex = {
        client: { config: { client: 'mysql2' } },
        raw: rawMysql,
      } as unknown as Knex;
      const okDiff: any = {
        columns: { create: [], delete: [{ name: 'authorId' }] },
        relations: {},
      };
      await analyzeRelationChanges(
        mysqlKnex,
        [],
        [
          {
            propertyName: 'author',
            type: 'many-to-one',
            targetTable: 'users',
          },
        ],
        okDiff,
        'posts',
        [],
        [],
      );
      expect(rawMysql).not.toHaveBeenCalled();

      const skippedRaw = vi.fn().mockResolvedValue({ rows: [{ column_name: 'authorId' }] });
      const skippedKnex = Object.assign(
        () => ({
          where: vi.fn().mockReturnThis(),
          select: vi.fn().mockReturnThis(),
          first: vi.fn().mockResolvedValue({ id: 1, primaryKeyType: 'int' }),
        }),
        {
          client: { config: { client: 'pg' } },
          raw: skippedRaw,
        },
      ) as unknown as Knex;
      await analyzeRelationChanges(
        skippedKnex,
        [],
        [
          {
            propertyName: 'author',
            type: 'many-to-one',
            targetTable: 'users',
          },
        ],
        { columns: { create: [], delete: [] }, relations: {} },
        'posts',
        [],
        [],
        undefined,
        { skipPhysicalConflictCheck: true },
      );
      expect(skippedRaw).not.toHaveBeenCalled();

      await analyzeRelationChanges(
        skippedKnex,
        [
          {
            id: 5,
            propertyName: 'tags',
            type: 'many-to-many',
            targetTable: 'tags',
            junctionTableName: 'posts_tags',
          },
        ],
        [
          {
            id: 5,
            propertyName: 'tags',
            type: 'many-to-one',
            targetTable: 'tags',
          },
        ],
        { columns: { create: [], delete: [] }, relations: {} },
        'posts',
        [],
        [],
        undefined,
        { skipPhysicalConflictCheck: true },
      );
      expect(skippedRaw).not.toHaveBeenCalled();

      await expect(
        analyzeRelationChanges(
          skippedKnex,
          [],
          [
            {
              propertyName: 'author',
              type: 'many-to-one',
              targetTable: 'users',
            },
          ],
          { columns: { create: [], delete: [] }, relations: {} },
          'posts',
          [],
          [{ name: 'authorId' }],
          undefined,
          { skipPhysicalConflictCheck: true },
        ),
      ).rejects.toThrow(/already exists or will be created/);

      await analyzeRelationChanges(
        skippedKnex,
        [],
        [
          {
            propertyName: 'author',
            type: 'many-to-one',
            targetTable: 'users',
          },
        ],
        {
          columns: { create: [], delete: [], rename: [{ oldName: 'authorId', newName: 'legacyAuthorId' }] },
          relations: {},
        },
        'posts',
        [],
        [],
      );
      expect(skippedRaw).not.toHaveBeenCalled();

      await expect(
        analyzeRelationChanges(
          skippedKnex,
          [],
          [
            {
              propertyName: 'author',
              type: 'many-to-one',
              targetTable: 'users',
            },
          ],
          { columns: { create: [], delete: [] }, relations: {} },
          'posts',
          [],
          [],
        ),
      ).rejects.toThrow(/already exists in physical database/);
      expect(skippedRaw).toHaveBeenCalledOnce();
    });

    it('RuntimeSchemaPhysicalPlannerService skips physical conflict check only for reverse downDiff', async () => {
      const generateSchemaDiff = vi.fn().mockResolvedValue({
        table: {},
        columns: {},
        relations: {},
        constraints: {},
      });
      const planner = new RuntimeSchemaPhysicalPlannerService({
        databaseConfigService: {} as any,
        knexService: { getKnex: () => ({}) } as any,
        queryBuilderService: { getDatabaseType: () => 'postgres' } as any,
        metadataCacheService: {} as any,
        sqlSchemaDiffService: { generateSchemaDiff } as any,
        mongoSchemaDiffService: {} as any,
      });

      const beforeMeta = { name: 'orders', relations: [{ id: 1 }] };
      const afterMeta = { name: 'orders', relations: [] };
      await planner.plan({
        backend: 'postgresql',
        tableName: 'orders',
        beforeMetadata: beforeMeta,
        afterMetadata: afterMeta,
        schemaChanged: true,
      });

      expect(generateSchemaDiff).toHaveBeenCalledTimes(2);
      expect(generateSchemaDiff.mock.calls[0]).toEqual([beforeMeta, afterMeta]);
      expect(generateSchemaDiff.mock.calls[1]).toEqual([
        afterMeta,
        beforeMeta,
        { skipPhysicalConflictCheck: true },
      ]);
    });
  });

  describe('S1#8: MySQL temporal precision & now(3) default in table-builder', () => {
    it('uses datetime(column, { precision: 3 }) and fn.now(3) when dbType is mysql', () => {
      const datetimeCalls: any[] = [];
      const defaultToCalls: any[] = [];
      const colChain: any = {
        notNullable: vi.fn().mockReturnThis(),
        nullable: vi.fn().mockReturnThis(),
        defaultTo: vi.fn((val: any) => {
          defaultToCalls.push(val);
          return colChain;
        }),
        unique: vi.fn().mockReturnThis(),
        comment: vi.fn().mockReturnThis(),
      };
      const tableBuilder: any = {
        increments: vi.fn(() => {
          const pkChain: any = {
            primary: vi.fn(() => pkChain),
            notNullable: vi.fn().mockReturnThis(),
            nullable: vi.fn().mockReturnThis(),
          };
          return pkChain;
        }),
        datetime: vi.fn((name: string, opts?: any) => {
          datetimeCalls.push({ name, opts });
          return colChain;
        }),
        timestamp: vi.fn(() => colChain),
        unique: vi.fn(),
        index: vi.fn(),
      };
      const knex: any = {
        fn: { now: vi.fn((p?: number) => `NOW(${p ?? ''})`) },
      };

      const schema: KnexTableSchema = {
        tableName: 'events',
        definition: {
          name: 'events',
          columns: [
            { name: 'id', type: 'integer', isPrimary: true, isGenerated: true },
            { name: 'happenedAt', type: 'datetime', defaultValue: 'now' },
            { name: 'legacyAt', type: 'timestamp' },
          ],
          relations: [],
        },
        junctionTables: [],
      };

      buildTableSchema(tableBuilder, schema, 'mysql', [schema], knex);

      expect(tableBuilder.timestamp).not.toHaveBeenCalled();
      expect(datetimeCalls).toContainEqual({
        name: 'happenedAt',
        opts: { precision: 3 },
      });
      expect(datetimeCalls).toContainEqual({
        name: 'legacyAt',
        opts: { precision: 3 },
      });
      expect(knex.fn.now).toHaveBeenCalledWith(3);
      expect(defaultToCalls).toContain('NOW(3)');
    });
  });

  describe('S1#10: quote-aware DDL splitting, case-preserving rollback, and relation diff keys', () => {
    it('splitSqlStatements preserves semicolons inside quotes, backticks, comments, and dollar blocks', () => {
      const mysqlBatch = [
        "ALTER TABLE `mixedCase` ADD COLUMN `status` ENUM('a;b', 'c\\'d', 'e''f') DEFAULT 'x;y';",
        '-- comment ; still ignored as delimiter\nALTER TABLE `mixedCase` ADD COLUMN `code;col` VARCHAR(20);',
        "/* block ; comment */ ALTER TABLE `mixedCase` ADD COLUMN `note` VARCHAR(10) DEFAULT 'ok'",
      ].join('\n');

      const mysqlStmts = splitSqlStatements(mysqlBatch, 'mysql');
      expect(mysqlStmts).toHaveLength(3);
      expect(mysqlStmts[0]).toContain("ENUM('a;b', 'c\\'d', 'e''f')");
      expect(mysqlStmts[1]).toContain('ADD COLUMN `code;col`');
      expect(mysqlStmts[2]).toContain("DEFAULT 'ok'");

      const pgBatch =
        'CREATE OR REPLACE FUNCTION foo() RETURNS void AS $$ BEGIN PERFORM 1; END; $$ LANGUAGE plpgsql; SELECT 1;';
      const pgStmts = splitSqlStatements(pgBatch, 'postgres');
      expect(pgStmts).toHaveLength(2);
      expect(pgStmts[0]).toContain('PERFORM 1;');
      expect(pgStmts[1]).toBe('SELECT 1');
    });

    it('generateRollbackSQL preserves mixed case and emits dialect-specific MySQL & PG rollback SQL', () => {
      expect(
        generateRollbackSQL(
          'ALTER TABLE `UserPosts` ADD COLUMN `DisplayName` VARCHAR(255)',
          'mysql',
        ),
      ).toBe('ALTER TABLE `UserPosts` DROP COLUMN `DisplayName`');

      expect(
        generateRollbackSQL(
          'ALTER TABLE `UserPosts` ADD CONSTRAINT `fk_UserPosts_AuthorId` FOREIGN KEY (`AuthorId`) REFERENCES `Users` (`id`)',
          'mysql',
        ),
      ).toBe('ALTER TABLE `UserPosts` DROP FOREIGN KEY `fk_UserPosts_AuthorId`');

      expect(
        generateRollbackSQL(
          'ALTER TABLE `UserPosts` ADD INDEX `idx_UserPosts_Title` (`Title`)',
          'mysql',
        ),
      ).toBe('ALTER TABLE `UserPosts` DROP INDEX `idx_UserPosts_Title`');

      expect(
        generateRollbackSQL('RENAME TABLE `OldTbl` TO `NewTbl`', 'mysql'),
      ).toBe('RENAME TABLE `NewTbl` TO `OldTbl`');

      expect(
        generateRollbackSQL(
          'ALTER TABLE `UserPosts` RENAME COLUMN `OldCol` TO `NewCol`',
          'mysql',
        ),
      ).toBe('ALTER TABLE `UserPosts` RENAME COLUMN `NewCol` TO `OldCol`');

      expect(
        generateRollbackSQL(
          'ALTER TABLE "UserPosts" ADD CONSTRAINT "fk_UserPosts_AuthorId" FOREIGN KEY ("AuthorId") REFERENCES "Users" ("id")',
          'postgres',
        ),
      ).toBe(
        'ALTER TABLE "UserPosts" DROP CONSTRAINT "fk_UserPosts_AuthorId"',
      );

      expect(
        generateRollbackSQL(
          'CREATE INDEX "idx_UserPosts_Title" ON "UserPosts" ("Title")',
          'postgres',
        ),
      ).toBe('DROP INDEX IF EXISTS "idx_UserPosts_Title"');
    });

    it('analyzeRelationChanges emits flat FK fields and createColumn cross-table ops', async () => {
      const targetTables = {
        whereIn: vi.fn().mockResolvedValue([
          { id: 1, name: 'users' },
          { id: 2, name: 'teams' },
          { id: 3, name: 'orgs' },
        ]),
      };
      const columnQuery = {
        join: vi.fn().mockReturnThis(),
        where: vi.fn().mockReturnThis(),
        select: vi.fn().mockReturnThis(),
        first: vi
          .fn()
          .mockResolvedValueOnce({ type: 'int' })
          .mockResolvedValueOnce({ type: 'uuid' }),
      };
      const knex: any = Object.assign(
        (tbl: string) =>
          tbl === 'enfyra_table'
            ? { select: vi.fn(() => targetTables) }
            : columnQuery,
        {
          client: { config: { client: 'pg' } },
          raw: vi.fn().mockResolvedValue({ rows: [] }),
        },
      );

      const diffPkChange: any = { columns: {}, relations: {} };
      await analyzeRelationChanges(
        knex,
        [
          {
            id: 10,
            propertyName: 'owner',
            type: 'many-to-one',
            targetTable: 'users',
            isNullable: true,
          },
        ],
        [
          {
            id: 10,
            propertyName: 'owner',
            type: 'many-to-one',
            targetTable: 'teams',
            isNullable: false,
            onDelete: 'CASCADE',
          },
        ],
        diffPkChange,
        'projects',
        [],
        [],
      );
      expect(diffPkChange.columns.create[0]).toMatchObject({
        name: 'ownerId',
        type: 'uuid',
        isForeignKey: true,
        foreignKeyTarget: 'teams',
        foreignKeyColumn: 'id',
        onDelete: 'CASCADE',
      });
      expect(diffPkChange.columns.create[0].foreignKey).toBeUndefined();

      const columnQueryO2m = {
        join: vi.fn().mockReturnThis(),
        where: vi.fn().mockReturnThis(),
        select: vi.fn().mockReturnThis(),
        first: vi.fn().mockResolvedValue({ type: 'int' }),
      };
      const knexO2m: any = Object.assign(
        () => columnQueryO2m,
        {
          client: { config: { client: 'pg' } },
          raw: vi.fn().mockResolvedValue({ rows: [] }),
        },
      );
      const diffO2m: any = { columns: {}, relations: {} };
      await analyzeRelationChanges(
        knexO2m,
        [
          {
            id: 20,
            propertyName: 'items',
            type: 'one-to-many',
            targetTable: 'users',
            mappedBy: 'project',
          },
        ],
        [
          {
            id: 20,
            propertyName: 'items',
            type: 'one-to-many',
            targetTable: 'orgs',
            mappedBy: 'project',
            onDelete: 'CASCADE',
          },
        ],
        diffO2m,
        'projects',
        [],
        [],
      );
      const createOp = diffO2m.crossTableOperations.find(
        (op: any) => op.operation === 'createColumn',
      );
      expect(createOp).toEqual({
        operation: 'createColumn',
        targetTable: 'orgs',
        column: {
          name: 'projectId',
          type: 'int',
          isNullable: true,
          isForeignKey: true,
          foreignKeyTarget: 'projects',
          foreignKeyColumn: 'id',
          onDelete: 'CASCADE',
        },
      });
    });
  });
});
