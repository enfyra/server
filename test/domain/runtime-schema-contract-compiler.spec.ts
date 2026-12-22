import { RuntimeSchemaContractCompilerService } from '../../src/modules/table-management';
import { verifySchemaMutationContractHash } from '../../src/shared/utils/schema-mutation-contract.util';
import type { PhysicalPlan } from '../../src/modules/table-management/types/runtime-schema-physical-plan.types';

function createCompiler(input?: {
  dbType?: 'postgres' | 'mysql' | 'mongodb';
  tables?: Map<string, any>;
  physicalPlan?: PhysicalPlan;
}) {
  return new RuntimeSchemaContractCompilerService({
    databaseConfigService: {
      getDbType: () => input?.dbType ?? 'postgres',
    } as any,
    runtimeRegistryService: {
      getMetadata: () => ({ tables: input?.tables ?? new Map() }),
    } as any,
    runtimeSchemaPhysicalPlannerService: {
      plan: async () => input?.physicalPlan ?? null,
    } as any,
  });
}

const baseTable = {
  id: 7,
  name: 'post',
  columns: [
    {
      id: 1,
      name: 'id',
      type: 'int',
      isNullable: false,
      isPrimary: true,
      isGenerated: true,
      defaultValue: null,
    },
    {
      id: 2,
      name: 'title',
      type: 'varchar',
      isNullable: false,
      isPrimary: false,
      isGenerated: false,
      defaultValue: null,
    },
  ],
  relations: [],
  uniques: null,
  indexes: null,
};

describe('RuntimeSchemaContractCompilerService', () => {
  it('compiles logical changes into dependency-derived phases', async () => {
    const compiler = createCompiler({ dbType: 'mysql' });
    const result = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: baseTable,
      afterMetadata: {
        ...baseTable,
        name: 'article',
        columns: [
          baseTable.columns[0],
          { ...baseTable.columns[1], name: 'heading' },
          {
            name: 'slug',
            type: 'varchar',
            isNullable: true,
            isPrimary: false,
            isGenerated: false,
            defaultValue: null,
          },
        ],
        indexes: [['slug']],
      },
    });

    expect(result.contract.backend).toBe('mysql');
    expect(result.contract.context.diff.renamedColumns).toEqual([
      { from: 'title', to: 'heading' },
    ]);
    expect(result.contract.changes.map((change) => change.kind)).toEqual([
      'rename-table',
      'add-column',
      'rename-column',
      'add-index',
    ]);
    expect(result.contract.phases.length).toBeGreaterThan(
      result.contract.changes.length,
    );
    expect(
      result.contract.phases
        .flatMap((phase) => phase.nodes)
        .filter((node) => node.completesChange),
    ).toHaveLength(result.contract.changes.length);
    expect(verifySchemaMutationContractHash(result.contract)).toBe(true);
  });

  it.each([
    {
      dbType: 'mysql' as const,
      physicalPlan: {
        backend: 'mysql' as const,
        upStatements: ['ALTER TABLE post ADD slug varchar(255)'],
        upBatch: 'ALTER TABLE post ADD slug varchar(255)',
        downStatements: ['ALTER TABLE post DROP COLUMN slug'],
        downBatch: 'ALTER TABLE post DROP COLUMN slug',
        metadataUpdate: { column: 'slug' },
        activeTableName: 'post',
      },
    },
    {
      dbType: 'mongodb' as const,
      physicalPlan: {
        backend: 'mongodb' as const,
        upDiff: { addedFields: ['slug'] },
        downDiff: { removedFields: ['slug'] },
      },
    },
  ])('preserves $dbType physical payloads in the compiled command graph', async ({ dbType, physicalPlan }) => {
    const result = await createCompiler({ dbType, physicalPlan }).compile({
      operation: 'update',
      tableName: 'post',
      beforeMetadata: baseTable,
      afterMetadata: {
        ...baseTable,
        columns: [...baseTable.columns, { name: 'slug', type: 'varchar', isNullable: true }],
      },
    });
    const commands = result.contract.phases.flatMap(phase => phase.nodes.map(node => node.command));
    const physical = commands.filter(command => command.kind === 'apply-physical-change');
    expect(physical.length).toBeGreaterThan(0);
    for (const command of physical) {
      expect(command.change).toBeDefined();
      expect(command.physicalPlan).toEqual(physicalPlan);
    }
    for (const command of commands.filter(command => command.kind !== 'apply-physical-change')) {
      expect(command).not.toHaveProperty('physicalPlan');
    }
    expect(verifySchemaMutationContractHash(result.contract)).toBe(true);
  });

  it('does not bake generated metadata ids into contract identity', async () => {
    const compiler = createCompiler();
    const buildPair = (idColId: number, titleColId: number) => {
      const before = {
        ...baseTable,
        columns: [
          { ...baseTable.columns[0], id: idColId },
          { ...baseTable.columns[1], id: titleColId },
        ],
      };
      const after = {
        ...before,
        columns: [
          before.columns[0],
          { ...before.columns[1], name: 'heading' },
          {
            name: 'slug',
            type: 'varchar',
            isNullable: true,
            isPrimary: false,
            isGenerated: false,
            defaultValue: null,
          },
        ],
      };
      return { before, after };
    };
    const first = buildPair(1, 100);
    const second = buildPair(11, 250);
    const preview = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      beforeMetadata: first.before,
      afterMetadata: first.after,
    });
    const confirm = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      beforeMetadata: second.before,
      afterMetadata: second.after,
    });

    expect(confirm.requiredConfirmHash).toBe(preview.requiredConfirmHash);
    expect(confirm.contract.contractHash).toBe(preview.contract.contractHash);
  });

  it('adds inverse relation cascade owners to the affected closure', async () => {
    const before = {
      ...baseTable,
      relations: [
        {
          id: 40,
          propertyName: 'comments',
          type: 'many-to-many',
          targetTableName: 'comment',
          junctionTableName: 'j_post_comment',
        },
      ],
    };
    const tables = new Map([
      [
        'comment',
        {
          name: 'comment',
          relations: [
            {
              id: 41,
              propertyName: 'posts',
              mappedById: 40,
            },
          ],
        },
      ],
    ]);
    const result = await createCompiler({ tables }).compile({
      operation: 'update',
      tableName: 'post',
      beforeMetadata: before,
      afterMetadata: { ...before, relations: [] },
    });

    expect(result.contract.context.affectedResources.tables).toEqual([
      'comment',
      'post',
    ]);
    expect(result.contract.context.affectedResources.relationIds).toEqual([
      '40',
      '41',
    ]);
    expect(
      result.contract.context.diff.owningSideInverseCascadeWarnings,
    ).toHaveLength(1);
  });

  it('returns an empty execution graph for a schema no-op', async () => {
    const result = await createCompiler({ dbType: 'mongodb' }).compile({
      operation: 'update',
      tableName: 'post',
      beforeMetadata: baseTable,
      afterMetadata: structuredClone(baseTable),
    });

    expect(result.contract.backend).toBe('mongodb');
    expect(result.contract.context.diff.schemaChanged).toBe(false);
    expect(result.contract.changes).toEqual([]);
    expect(result.contract.phases).toEqual([]);
  });

  it('treats publication visibility changes as altered columns', async () => {
    const result = await createCompiler().compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: baseTable,
      afterMetadata: {
        ...baseTable,
        columns: [
          baseTable.columns[0],
          { ...baseTable.columns[1], isPublished: false },
        ],
      },
    });

    expect(result.contract.context.diff.changedColumns).toEqual(['title']);
    expect(result.contract.changes).toEqual([
      expect.objectContaining({ kind: 'alter-column', label: 'alter column title' }),
    ]);
  });

  it('compiles table metadata-only changes into executable phases', async () => {
    const compiler = createCompiler();
    const result = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: { ...baseTable, isSingleRecord: true },
      afterMetadata: { ...baseTable, isSingleRecord: false },
    });

    expect(result.contract.context.diff.schemaChanged).toBe(false);
    expect(result.contract.changes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ kind: 'alter-table-metadata' }),
      ]),
    );
    expect(
      result.contract.phases
        .flatMap((phase) => phase.nodes)
        .some((node) => node.command.kind === 'apply-physical-change'),
    ).toBe(true);
  });

  it('compiles field permission-only changes into executable metadata phases', async () => {
    const compiler = createCompiler();
    const result = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: {
        ...baseTable,
        columns: [
          ...baseTable.columns,
          {
            id: 3,
            name: 'secret',
            type: 'varchar',
            isNullable: true,
            isPrimary: false,
            isGenerated: false,
            defaultValue: null,
            fieldPermissions: [
              { id: 9, action: 'read', effect: 'deny', role: { id: 2 } },
            ],
          },
        ],
      },
      afterMetadata: {
        ...baseTable,
        columns: [
          ...baseTable.columns,
          {
            id: 3,
            name: 'secret',
            type: 'varchar',
            isNullable: true,
            isPrimary: false,
            isGenerated: false,
            defaultValue: null,
            fieldPermissions: [],
          },
        ],
      },
    });

    expect(result.contract.context.diff.schemaChanged).toBe(false);
    expect(result.contract.context.diff.policyMetadataChanged).toBe(true);
    expect(result.contract.changes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ kind: 'sync-policy-metadata' }),
      ]),
    );
    expect(result.contract.phases).not.toEqual([]);
  });

  it('compiles explicit inversePropertyName clearing into executable metadata-only phases without affecting omitted snapshots', async () => {
    const compiler = createCompiler();
    const withOwningRelation = {
      ...baseTable,
      relations: [
        {
          id: 413,
          propertyName: 'model',
          type: 'many-to-one',
          targetTableName: 'suprom_models',
          isNullable: false,
          onDelete: 'RESTRICT',
        },
      ],
    };

    const omittedResult = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: withOwningRelation,
      afterMetadata: withOwningRelation,
    });
    expect(omittedResult.contract.changes).toEqual([]);
    expect(omittedResult.contract.phases).toEqual([]);

    const detachedResult = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: withOwningRelation,
      afterMetadata: {
        ...withOwningRelation,
        relations: [
          {
            ...withOwningRelation.relations[0],
            inversePropertyName: null,
          },
        ],
      },
    });
    expect(detachedResult.contract.context.diff.schemaChanged).toBe(false);
    expect(detachedResult.contract.changes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: 'runtime:alter-table-metadata:post:detach-inverse:model',
          kind: 'alter-table-metadata',
        }),
      ]),
    );
    expect(detachedResult.contract.phases).not.toEqual([]);
    expect(detachedResult.contract.mutationId).not.toBe(
      omittedResult.contract.mutationId,
    );
  });

  it('treats omitted policy collections on a new column as empty', async () => {
    const compiler = createCompiler();
    const before = {
      ...baseTable,
      columns: baseTable.columns.map((column) => ({
        ...column,
        fieldPermissions: [],
        rules: [],
      })),
    };
    const addedColumn = {
      name: 'transport',
      type: 'enum',
      isNullable: false,
      isPrimary: false,
      isGenerated: false,
      defaultValue: 'unified',
      options: ['unified', 'codex'],
    };
    const omittedPolicy = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: before,
      afterMetadata: {
        ...before,
        columns: [...before.columns, addedColumn],
      },
    });
    const materializedPolicy = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: before,
      afterMetadata: {
        ...before,
        columns: [
          ...before.columns,
          { ...addedColumn, fieldPermissions: [], rules: [] },
        ],
      },
    });

    expect(
      omittedPolicy.contract.context.targetPolicyMetadataRevision,
    ).toBe(materializedPolicy.contract.context.targetPolicyMetadataRevision);
    expect(omittedPolicy.contract.context.diff.policyMetadataChanged).toBe(false);
  });

  it('does not include policy-empty generated timestamp columns in policy revision', async () => {
    const compiler = createCompiler();
    const policyColumn = {
      id: 3,
      name: 'secret',
      type: 'varchar',
      isNullable: true,
      isPrimary: false,
      isGenerated: false,
      defaultValue: null,
      fieldPermissions: [
        { id: 9, action: 'read', effect: 'deny', role: { id: 2 } },
      ],
      rules: [],
    };
    const logicalTarget = {
      ...baseTable,
      columns: [...baseTable.columns, policyColumn],
    };
    const persistedTarget = {
      ...logicalTarget,
      columns: [
        ...logicalTarget.columns,
        {
          name: 'createdAt',
          type: 'datetime',
          fieldPermissions: [],
          rules: [],
        },
        {
          name: 'updatedAt',
          type: 'datetime',
          fieldPermissions: [],
          rules: [],
        },
      ],
    };

    const logical = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: logicalTarget,
      afterMetadata: logicalTarget,
    });
    const persisted = await compiler.compile({
      operation: 'update',
      tableName: 'post',
      tableId: 7,
      beforeMetadata: logicalTarget,
      afterMetadata: persistedTarget,
    });

    expect(logical.contract.context.targetPolicyMetadataRevision).toBe(
      persisted.contract.context.targetPolicyMetadataRevision,
    );
  });
});
