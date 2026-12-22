import { describe, expect, it } from 'vitest';
import { SqlTableMetadataWriterService } from '../../src/modules/table-management';
import { DatabaseConfigService } from '../../src/shared/services';
import { normalizeTableConstraints } from '../../src/modules/table-management/utils/table-constraints.util';

function createQueryRunner(existingRelations: Record<number, any> = {}) {
  const inserts: Record<string, any[]> = {};
  const deletes: Array<{ table: string; where?: any; whereIn?: any }> = [];
  let nextRelationId = 700;

  const runner: any = (table: string) => {
    const state: any = { table, whereValue: null, whereInValue: null };
    const resolveRows = () => {
      if (table === 'enfyra_relation') {
        if (state.whereValue?.sourceTableId !== undefined) {
          return Object.values(existingRelations).filter(
            (row: any) => row.sourceTableId === state.whereValue.sourceTableId,
          );
        }
        if (state.whereInValue?.column === 'mappedById') {
          return Object.values(existingRelations).filter((row: any) =>
            state.whereInValue.values.includes(row.mappedById),
          );
        }
      }
      if (table === 'enfyra_table' && state.whereInValue?.column === 'id') {
        return [
          { id: 1, name: 'courses' },
          { id: 2, name: 'users' },
        ].filter((row) => state.whereInValue.values.includes(row.id));
      }
      return [];
    };
    const builder: any = {
      where(value: any) {
        state.whereValue = value;
        return builder;
      },
      whereIn(column: string, values: any[]) {
        state.whereInValue = { column, values };
        return builder;
      },
      select() {
        return builder;
      },
      first() {
        if (
          table === 'enfyra_relation' &&
          state.whereValue?.sourceTableId !== undefined &&
          state.whereValue?.propertyName !== undefined
        ) {
          const relation = Object.values(existingRelations).find(
            (row: any) =>
              row.sourceTableId === state.whereValue.sourceTableId &&
              row.propertyName === state.whereValue.propertyName,
          );
          return Promise.resolve(relation ?? null);
        }
        if (
          table === 'enfyra_relation' &&
          state.whereValue?.sourceTableId === 2 &&
          state.whereValue?.propertyName === 'posts'
        ) {
          return Promise.resolve(null);
        }
        if (table === 'enfyra_relation' && state.whereValue?.id === 701) {
          return Promise.resolve(inserts.enfyra_relation?.[0] ?? null);
        }
        if (
          table === 'enfyra_relation' &&
          existingRelations[state.whereValue?.id]
        ) {
          return Promise.resolve(existingRelations[state.whereValue.id]);
        }
        return Promise.resolve(null);
      },
      update(data: any) {
        inserts[table] = inserts[table] || [];
        inserts[table].push({ __update: true, ...data });
        return Promise.resolve(1);
      },
      delete() {
        deletes.push({
          table,
          where: state.whereValue,
          whereIn: state.whereInValue,
        });
        return Promise.resolve(1);
      },
      insert(data: any) {
        const rows = Array.isArray(data) ? data : [data];
        inserts[table] = inserts[table] || [];
        for (const row of rows) {
          inserts[table].push({ ...row });
        }
        if (table === 'enfyra_relation') {
          return Promise.resolve([nextRelationId++]);
        }
        return Promise.resolve([1]);
      },
      then(resolve: any, reject: any) {
        return Promise.resolve(resolveRows()).then(resolve, reject);
      },
    };
    return builder;
  };

  return { runner, inserts, deletes };
}

describe('SqlTableMetadataWriterService relation onDelete metadata', () => {
  it('persists a column isUnique intent as a table unique constraint', async () => {
    const originalDatabaseConfig = (DatabaseConfigService as any).instance;
    DatabaseConfigService.overrideForTesting('postgres');
    const updates: any[] = [];
    const runner: any = (table: string) => {
      const builder: any = {
        where: () => builder,
        whereIn: () => builder,
        select: async () => [],
        first: async () => null,
        update: async (data: any) => {
          if (table === 'enfyra_table') updates.push(data);
          return 1;
        },
        delete: async () => 1,
        insert: () => ({
          returning: async () => [{ id: 1 }],
        }),
      };
      return builder;
    };
    const service = new SqlTableMetadataWriterService();
    const constraints = normalizeTableConstraints({
      uniques: [],
      indexes: [],
      columns: [{ name: 'as', isUnique: true }],
    });

    try {
      await service.writeTableMetadataUpdates(
        runner,
        1,
        {
          name: 'gateway_models',
          uniques: constraints.uniques as any,
          indexes: constraints.indexes as any,
          columns: [{ name: 'as', type: 'varchar', isUnique: true }],
          relations: [],
        },
        { id: 1, name: 'gateway_models', uniques: '[]', indexes: '[]' },
        new Set<string>(),
      );
    } finally {
      (DatabaseConfigService as any).instance = originalDatabaseConfig;
    }

    expect(updates[0]?.uniques).toBe(JSON.stringify([['as']]));
  });

  it('removes a single-column unique when the column intent is explicitly false', async () => {
    const originalDatabaseConfig = (DatabaseConfigService as any).instance;
    DatabaseConfigService.overrideForTesting('postgres');
    const updates: any[] = [];
    const constraints = normalizeTableConstraints({
      uniques: [['modelName']],
      indexes: [],
      columns: [{ name: 'modelName', isUnique: false }],
    });
    const runner: any = (table: string) => {
      const query: any = {
        where: () => query,
        select: async () => [],
        update: async (data: any) => updates.push(data),
      };
      if (table === 'enfyra_column')
        query.select = async () => [
          { id: 99, name: 'modelName', type: 'varchar', tableId: 1 },
        ];
      return query;
    };

    try {
      await new SqlTableMetadataWriterService().writeTableMetadataUpdates(
        runner,
        1,
        {
          name: 'gateway_models',
          uniques: constraints.uniques as any,
          indexes: constraints.indexes as any,
          columns: [
            { id: 99, name: 'modelName', type: 'varchar', isUnique: false },
          ],
          relations: [],
        },
        {
          id: 1,
          name: 'gateway_models',
          uniques: JSON.stringify([['modelName']]),
          indexes: '[]',
        },
        new Set<string>(),
      );
    } finally {
      (DatabaseConfigService as any).instance = originalDatabaseConfig;
    }

    expect(updates[0]?.uniques).toBe(JSON.stringify([]));
  });

  it('persists onDelete for owning and inverse relations', async () => {
    const { runner, inserts } = createQueryRunner();
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      1,
      {
        name: 'posts',
        columns: [],
        relations: [
          {
            propertyName: 'author',
            type: 'many-to-one',
            targetTable: { id: 2 },
            inversePropertyName: 'posts',
            isNullable: false,
            onDelete: 'CASCADE',
          },
        ],
      },
      { id: 1, name: 'posts', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    const relationRows = inserts.enfyra_relation || [];
    const owning = relationRows.find((row) => row.propertyName === 'author');
    const inverse = relationRows.find((row) => row.propertyName === 'posts');

    expect(owning?.onDelete).toBe('CASCADE');
    expect(inverse?.onDelete).toBe('CASCADE');
  });

  it('normalizes string target table IDs before resolving target metadata', async () => {
    const { runner, inserts } = createQueryRunner();
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      1,
      {
        name: 'posts',
        columns: [],
        relations: [
          {
            propertyName: 'likedBy',
            type: 'many-to-many',
            targetTable: { id: '2' as any },
          },
        ],
      },
      { id: 1, name: 'posts', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    const relationRows = inserts.enfyra_relation || [];
    const relation = relationRows.find((row) => row.propertyName === 'likedBy');

    expect(relation?.targetTableId).toBe(2);
    expect(relation?.junctionTableName).toBeTruthy();
  });

  it('preserves mappedById when updating an inverse relation without remapping it', async () => {
    const { runner, inserts } = createQueryRunner({
      801: {
        id: 801,
        propertyName: 'courses',
        type: 'many-to-many',
        targetTableId: 1,
        mappedById: 700,
        junctionTableName: 'course_students',
        junctionSourceColumn: 'studentId',
        junctionTargetColumn: 'courseId',
      },
    });
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      2,
      {
        name: 'students',
        columns: [],
        relations: [
          {
            id: 801,
            propertyName: 'enrolledCourses',
            type: 'many-to-many',
            targetTable: { id: 1 },
          },
        ],
      },
      { id: 2, name: 'students', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    const relationRows = inserts.enfyra_relation || [];
    const update = relationRows.find((row) => row.__update);

    expect(update?.mappedById).toBe(700);
    expect(update?.junctionTableName).toBe('course_students');
    expect(update?.junctionSourceColumn).toBe('studentId');
    expect(update?.junctionTargetColumn).toBe('courseId');
    expect(update?.foreignKeyColumn).toBeUndefined();
  });

  it('preserves inverse relations when a retained owning relation omits inversePropertyName', async () => {
    const { runner, deletes } = createQueryRunner({
      700: {
        id: 700,
        sourceTableId: 1,
        targetTableId: 2,
        propertyName: 'forceVisibleForUsers',
        type: 'many-to-many',
      },
      801: {
        id: 801,
        sourceTableId: 2,
        targetTableId: 1,
        propertyName: 'forcedAnnouncements',
        type: 'many-to-many',
        mappedById: 700,
      },
    });
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      1,
      {
        name: 'announcements',
        columns: [],
        relations: [
          {
            id: 700,
            propertyName: 'forceVisibleForUsers',
            type: 'many-to-many',
            targetTable: { id: 2 },
          },
        ],
      },
      { id: 1, name: 'announcements', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    expect(
      deletes.some(
        (entry) =>
          entry.table === 'enfyra_relation' &&
          entry.whereIn?.column === 'mappedById',
      ),
    ).toBe(false);
  });

  it('preserves inverse relations when inversePropertyName is explicitly undefined', async () => {
    const { runner, deletes } = createQueryRunner({
      700: {
        id: 700,
        sourceTableId: 1,
        targetTableId: 2,
        propertyName: 'model',
        type: 'many-to-one',
      },
      801: {
        id: 801,
        sourceTableId: 2,
        targetTableId: 1,
        propertyName: 'roms',
        type: 'one-to-many',
        mappedById: 700,
      },
    });
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      1,
      {
        name: 'suprom_roms',
        columns: [],
        relations: [
          {
            id: 700,
            propertyName: 'model',
            type: 'many-to-one',
            targetTable: { id: 2 },
            inversePropertyName: undefined,
          },
        ],
      },
      { id: 1, name: 'suprom_roms', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    expect(
      deletes.some(
        (entry) =>
          entry.table === 'enfyra_relation' &&
          entry.whereIn?.column === 'mappedById',
      ),
    ).toBe(false);
  });

  it.each([null, '', '   '])(
    'detaches an inverse relation only when inversePropertyName is explicitly cleared (%j)',
    async (clearedValue) => {
      const { runner, deletes } = createQueryRunner({
        700: {
          id: 700,
          sourceTableId: 1,
          targetTableId: 2,
          propertyName: 'forceVisibleForUsers',
          type: 'many-to-many',
        },
        801: {
          id: 801,
          sourceTableId: 2,
          targetTableId: 1,
          propertyName: 'forcedAnnouncements',
          type: 'many-to-many',
          mappedById: 700,
        },
      });
      const service = new SqlTableMetadataWriterService();
      const affectedTableNames = new Set<string>();

      await service.writeTableMetadataUpdates(
        runner,
        1,
        {
          name: 'announcements',
          columns: [],
          relations: [
            {
              id: 700,
              propertyName: 'forceVisibleForUsers',
              type: 'many-to-many',
              targetTable: { id: 2 },
              inversePropertyName: clearedValue as any,
            },
          ],
        },
        { id: 1, name: 'announcements', uniques: '[]', indexes: '[]' },
        affectedTableNames,
      );

      expect(deletes).toContainEqual({
        table: 'enfyra_relation',
        where: null,
        whereIn: { column: 'mappedById', values: [700] },
      });
    },
  );

  it('still cascade-deletes inverse relations when the owning relation is deleted', async () => {
    const { runner, deletes } = createQueryRunner({
      700: {
        id: 700,
        sourceTableId: 1,
        targetTableId: 2,
        propertyName: 'model',
        type: 'many-to-one',
      },
      801: {
        id: 801,
        sourceTableId: 2,
        targetTableId: 1,
        propertyName: 'roms',
        type: 'one-to-many',
        mappedById: 700,
      },
    });
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      1,
      {
        name: 'suprom_roms',
        columns: [],
        relations: [],
      },
      { id: 1, name: 'suprom_roms', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    expect(deletes).toContainEqual({
      table: 'enfyra_relation',
      where: null,
      whereIn: { column: 'mappedById', values: [700] },
    });
    expect(deletes).toContainEqual({
      table: 'enfyra_relation',
      where: null,
      whereIn: { column: 'id', values: [700] },
    });
  });

  it('copies owning FK metadata when creating an inverse relation via mappedBy', async () => {
    const { runner, inserts } = createQueryRunner({
      701: {
        id: 701,
        sourceTableId: 1,
        propertyName: 'mentor',
        type: 'many-to-one',
        targetTableId: 2,
        foreignKeyColumn: 'teacherId',
        referencedColumn: 'id',
        constraintName: 'fk_courses_teacher',
      },
    });
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      2,
      {
        name: 'teachers',
        columns: [],
        relations: [
          {
            propertyName: 'mentoredCourses',
            type: 'one-to-many',
            targetTable: { id: 1 },
            mappedBy: 'mentor',
          },
        ],
      },
      { id: 2, name: 'teachers', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    const relationRows = inserts.enfyra_relation || [];
    const inverse = relationRows.find(
      (row) => row.propertyName === 'mentoredCourses',
    );

    expect(inverse?.mappedById).toBe(701);
    expect(inverse?.foreignKeyColumn).toBe('teacherId');
    expect(inverse?.referencedColumn).toBe('id');
    expect(inverse?.constraintName).toBe('fk_courses_teacher');
  });

  it('defaults onDelete to RESTRICT when isNullable is false and SET NULL when nullable', async () => {
    const { runner, inserts } = createQueryRunner();
    const service = new SqlTableMetadataWriterService();

    await service.writeTableMetadataUpdates(
      runner,
      1,
      {
        name: 'orders',
        columns: [],
        relations: [
          {
            propertyName: 'plan',
            type: 'many-to-one',
            targetTable: { id: 2 },
            inversePropertyName: 'orders',
            isNullable: false,
          },
          {
            propertyName: 'coupon',
            type: 'many-to-one',
            targetTable: { id: 2 },
            inversePropertyName: 'couponOrders',
          },
        ],
      },
      { id: 1, name: 'orders', uniques: '[]', indexes: '[]' },
      new Set<string>(),
    );

    const relationRows = inserts.enfyra_relation || [];
    expect(relationRows.find((row) => row.propertyName === 'plan')?.onDelete).toBe(
      'RESTRICT',
    );
    expect(relationRows.find((row) => row.propertyName === 'orders')?.onDelete).toBe(
      'RESTRICT',
    );
    expect(
      relationRows.find((row) => row.propertyName === 'coupon')?.onDelete,
    ).toBe('SET NULL');
    expect(
      relationRows.find((row) => row.propertyName === 'couponOrders')?.onDelete,
    ).toBe('SET NULL');
  });
});
