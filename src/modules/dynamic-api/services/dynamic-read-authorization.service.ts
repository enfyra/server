import { getForeignKeyColumnName } from '@enfyra/kernel';
import {
  BadRequestException,
  ForbiddenException,
} from '../../../domain/exceptions';
import type { EnfyraMetadata } from '../../../engines/cache/services/metadata-cache.service';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import type { TResolvedTableFieldPolicy } from '../../../shared/types/field-permission-resolved.types';
import { normalizeDynamicReadProjection } from '../utils/field-selection.util';
import {
  decideResolvedFieldPermission,
  formatFieldPermissionErrorMessage,
  getResolvedConditionalFields,
  resolveTableFieldPolicy,
} from '../../../shared/utils/field-permission.util';

type ReadMetadataColumn = {
  name: string;
  isEncrypted?: boolean;
  isPrimary?: boolean;
  isPublished?: boolean;
};

type ReadMetadataRelation = {
  propertyName: string;
  type?: string;
  mappedBy?: string;
  isInverse?: boolean;
  foreignKeyColumn?: string;
  targetTable?: string;
  targetTableName?: string;
  isPublished?: boolean;
};

type ReadMetadataTable = {
  columns?: ReadMetadataColumn[];
  relations?: ReadMetadataRelation[];
};

type ReadDeepEntry = {
  fields?: string | string[];
  filter?: unknown;
  sort?: string | string[];
  deep?: Record<string, ReadDeepEntry>;
};

type DynamicReadAuthorizationContext = {
  $user?: Record<string, unknown> | null;
  $query?: {
    filter?: unknown;
    sort?: unknown;
  };
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function getTableMetadata(
  metadata: EnfyraMetadata,
  tableName: string,
): ReadMetadataTable | null {
  const table = metadata.tables.get(tableName);
  return isRecord(table) ? (table as ReadMetadataTable) : null;
}

function getSort(value: unknown): string | string[] | undefined {
  if (typeof value === 'string') return value;
  return Array.isArray(value) && value.every((item) => typeof item === 'string')
    ? value
    : undefined;
}

type ReadTableIndex = {
  table: ReadMetadataTable | null;
  columnsByName: Map<string, ReadMetadataColumn>;
  relationsByName: Map<string, ReadMetadataRelation>;
  fkColumnToRelation: Map<string, ReadMetadataRelation>;
};

export class DynamicReadAuthorizationService {
  private readonly metadataHasEncryptedCache = new WeakMap<object, boolean>();
  private readonly metadataTableIndexCache = new WeakMap<
    object,
    Map<string, ReadTableIndex>
  >();

  constructor(
    private readonly deps: {
      runtimeRegistryService: RuntimeRegistryService;
    },
  ) {}

  private getMetadataTableCache(): Map<string, ReadTableIndex> {
    const metadata = this.deps.runtimeRegistryService.getMetadata?.();
    if (!metadata || typeof metadata !== 'object') {
      return new Map<string, ReadTableIndex>();
    }
    let tableCache = this.metadataTableIndexCache.get(metadata);
    if (!tableCache) {
      tableCache = new Map<string, ReadTableIndex>();
      this.metadataTableIndexCache.set(metadata, tableCache);
    }
    return tableCache;
  }

  private buildTableIndex(table: ReadMetadataTable | null): ReadTableIndex {
    const columnsByName = new Map<string, ReadMetadataColumn>();
    const relationsByName = new Map<string, ReadMetadataRelation>();
    const fkColumnToRelation = new Map<string, ReadMetadataRelation>();
    if (table?.columns) {
      for (const col of table.columns) {
        columnsByName.set(col.name, col);
      }
    }
    if (table?.relations) {
      for (const rel of table.relations) {
        relationsByName.set(rel.propertyName, rel);
        if (
          rel.type === 'many-to-one' ||
          (rel.type === 'one-to-one' && !rel.isInverse && !rel.mappedBy)
        ) {
          fkColumnToRelation.set(
            rel.foreignKeyColumn || getForeignKeyColumnName(rel.propertyName),
            rel,
          );
        }
      }
    }
    return { table, columnsByName, relationsByName, fkColumnToRelation };
  }

  private getIndexedTable(
    tableName: string,
    tableCache: Map<string, ReadTableIndex>,
  ): ReadTableIndex {
    let entry = tableCache.get(tableName);
    if (!entry) {
      const raw = this.deps.runtimeRegistryService.lookupTableByName(tableName);
      entry = this.buildTableIndex(
        isRecord(raw) ? (raw as ReadMetadataTable) : null,
      );
      tableCache.set(tableName, entry);
    }
    return entry;
  }

  private async getTablePolicy(
    tableName: string,
    user: unknown,
    policyCache: Map<string, TResolvedTableFieldPolicy>,
  ): Promise<TResolvedTableFieldPolicy> {
    const existing = policyCache.get(tableName);
    if (existing) return existing;
    const resolved = await resolveTableFieldPolicy(
      this.deps.runtimeRegistryService,
      user,
      tableName,
      'read',
    );
    policyCache.set(tableName, resolved);
    return resolved;
  }

  async assertQueryAllowed({
    tableName,
    context,
    enforceFieldPermission,
    policyCache,
  }: {
    tableName: string;
    context: DynamicReadAuthorizationContext;
    enforceFieldPermission: boolean;
    policyCache?: Map<string, TResolvedTableFieldPolicy>;
  }): Promise<void> {
    if (!enforceFieldPermission) {
      return;
    }
    await this.assertQueryAllowedInternal(
      { tableName, context, enforceFieldPermission },
      policyCache ?? new Map<string, TResolvedTableFieldPolicy>(),
      this.getMetadataTableCache(),
    );
  }

  private async assertQueryAllowedInternal(
    {
      tableName,
      context,
      enforceFieldPermission,
    }: {
      tableName: string;
      context: DynamicReadAuthorizationContext;
      enforceFieldPermission: boolean;
    },
    policyCache: Map<string, TResolvedTableFieldPolicy>,
    tableCache: Map<string, ReadTableIndex>,
  ): Promise<void> {
    if (!enforceFieldPermission) {
      return;
    }
    const isRoot = context.$user?.isRootAdmin === true;

    const checked = new Set<string>();
    const checkField = async (
      currentTable: string,
      name: string,
    ): Promise<string | undefined> => {
      const { columnsByName, relationsByName, fkColumnToRelation } =
        this.getIndexedTable(currentTable, tableCache);
      const column = columnsByName.get(name);
      const fkRelation = fkColumnToRelation.get(name);
      const relation = relationsByName.get(name) ?? fkRelation;
      if (!column && !relation) return;
      const subjects: Array<{
        type: 'column' | 'relation';
        subjectName: string;
        isPublished: boolean;
      }> = [];
      if (column && !relationsByName.has(name)) {
        subjects.push({
          type: 'column',
          subjectName: name,
          isPublished: column.isPublished !== false,
        });
      }
      if (relation) {
        subjects.push({
          type: 'relation',
          subjectName: relation.propertyName,
          isPublished: relation.isPublished !== false,
        });
      }
      for (const subject of subjects) {
        const key = `${currentTable}\0${subject.type}\0${subject.subjectName}`;
        if (checked.has(key)) continue;
        if (isRoot && subject.isPublished) {
          checked.add(key);
          continue;
        }
        const resolved = await this.getTablePolicy(
          currentTable,
          context.$user,
          policyCache,
        );
        const conditional = getResolvedConditionalFields(
          resolved,
          subject.type,
          subject.subjectName,
        );
        const decision = decideResolvedFieldPermission(
          resolved,
          subject.type,
          subject.subjectName,
          null,
          subject.isPublished,
        );
        if (conditional !== null || !decision.allowed) {
          throw new ForbiddenException(
            formatFieldPermissionErrorMessage({
              action: 'filter',
              tableName: currentTable,
              fields: [{ type: subject.type, name: subject.subjectName }],
            }),
          );
        }
        checked.add(key);
      }
      return relation?.targetTableName ?? relation?.targetTable;
      return relation?.targetTableName ?? relation?.targetTable;
    };
    const checkPath = async (
      currentTable: string,
      path: string,
    ): Promise<void> => {
      const parts = path
        .split('.')
        .map((part) => part.trim())
        .filter(Boolean);
      for (const [index, part] of parts.entries()) {
        const target = await checkField(currentTable, part);
        if (index < parts.length - 1) {
          if (!target) return;
          currentTable = target;
        }
      }
    };
    const ancestors = new Set<object>();
    const walkFilter = async (
      node: unknown,
      currentTable: string,
      depth = 0,
    ): Promise<void> => {
      if (!node || typeof node !== 'object') return;
      if (depth > 64 || ancestors.has(node))
        throw new BadRequestException('Invalid filter structure');
      ancestors.add(node);
      try {
        if (Array.isArray(node)) {
          for (const entry of node)
            await walkFilter(entry, currentTable, depth + 1);
          return;
        }
        for (const [name, value] of Object.entries(node)) {
          if (name === '_and' || name === '_or' || name === '_not') {
            await walkFilter(value, currentTable, depth + 1);
            continue;
          }
          await checkPath(currentTable, name);
          const relation = this.getIndexedTable(
            currentTable,
            tableCache,
          ).relationsByName.get(name);
          const target = relation?.targetTableName ?? relation?.targetTable;
          if (target) await walkFilter(value, target, depth + 1);
        }
      } finally {
        ancestors.delete(node);
      }
    };
    await walkFilter(context.$query?.filter, tableName);
    const sort = getSort(context.$query?.sort);
    const tokens = Array.isArray(sort) ? sort : (sort?.split(',') ?? []);
    for (const token of tokens) {
      const field = token.trim().replace(/^-/, '');
      const aggregate = field.match(/^_(count|max|min)\(([^)]+)\)$/);
      await checkPath(tableName, aggregate?.[2] ?? field);
    }
  }

  async stripDeniedFields(params: {
    tableName: string;
    fields: string | string[] | undefined;
    deep: Record<string, ReadDeepEntry> | undefined;
    context: DynamicReadAuthorizationContext;
    enforceFieldPermission: boolean;
    policyCache?: Map<string, TResolvedTableFieldPolicy>;
  }): Promise<{
    fields: string | string[] | undefined;
    deep: Record<string, ReadDeepEntry> | undefined;
    needsPostSql: boolean;
  }> {
    if (!params.enforceFieldPermission) {
      return {
        fields: params.fields,
        deep: params.deep,
        needsPostSql: false,
      };
    }
    return this.stripDeniedFieldsInternal(
      params,
      params.policyCache ?? new Map<string, TResolvedTableFieldPolicy>(),
      this.getMetadataTableCache(),
    );
  }

  private async stripDeniedFieldsInternal(
    {
      tableName,
      fields,
      deep,
      context,
      enforceFieldPermission,
    }: {
      tableName: string;
      fields: string | string[] | undefined;
      deep: Record<string, ReadDeepEntry> | undefined;
      context: DynamicReadAuthorizationContext;
      enforceFieldPermission: boolean;
    },
    policyCache: Map<string, TResolvedTableFieldPolicy>,
    tableCache: Map<string, ReadTableIndex>,
  ): Promise<{
    fields: string | string[] | undefined;
    deep: Record<string, ReadDeepEntry> | undefined;
    needsPostSql: boolean;
  }> {
    if (!enforceFieldPermission) {
      return { fields, deep, needsPostSql: false };
    }
    const isRoot = context.$user?.isRootAdmin === true;

    const {
      table: tableMetadata,
      columnsByName,
      relationsByName,
      fkColumnToRelation,
    } = this.getIndexedTable(tableName, tableCache);
    if (!tableMetadata) return { fields, deep, needsPostSql: false };

    let hasConditionalPending = false;
    const rawTokens = !fields
      ? []
      : (typeof fields === 'string' ? [fields] : fields).flatMap((entry) =>
          typeof entry === 'string'
            ? entry
                .split(',')
                .map((item) => item.trim())
                .filter(Boolean)
            : [],
        );
    const isWildcard =
      !fields || rawTokens.length === 0 || rawTokens.includes('*');
    const fieldList = isWildcard
      ? [
          ...new Set([
            ...columnsByName.keys(),
            ...relationsByName.keys(),
            ...rawTokens.filter((token) => token !== '*' && token.includes('.')),
          ]),
        ]
      : rawTokens;

    const columnsToCheck = new Set<string>();
    const relationsToCheck = new Set<string>();
    for (const field of fieldList) {
      const [first] = field.split('.');
      if (!first) continue;
      if (columnsByName.has(first)) columnsToCheck.add(first);
      if (relationsByName.has(first)) {
        relationsToCheck.add(first);
      } else if (fkColumnToRelation.has(first)) {
        relationsToCheck.add(fkColumnToRelation.get(first)!.propertyName);
      }
    }
    for (const relationName of Object.keys(deep ?? {})) {
      if (relationsByName.has(relationName)) relationsToCheck.add(relationName);
    }

    let resolvedPolicy: TResolvedTableFieldPolicy | undefined;
    const ensurePolicy = async () =>
      (resolvedPolicy ??= await this.getTablePolicy(
        tableName,
        context.$user,
        policyCache,
      ));

    const dependencies = new Set<string>();
    const deniedColumns = new Set<string>();
    for (const name of columnsToCheck) {
      const column = columnsByName.get(name);
      if (column?.isPrimary === true) continue;
      if (isRoot && column?.isPublished !== false) continue;
      const policy = await ensurePolicy();
      const conditionalFields = getResolvedConditionalFields(
        policy,
        'column',
        name,
      );
      if (conditionalFields !== null) {
        hasConditionalPending = true;
        for (const field of conditionalFields) dependencies.add(field);
        continue;
      }
      const decision = decideResolvedFieldPermission(
        policy,
        'column',
        name,
        null,
        column?.isPublished !== false,
      );
      if (!decision.allowed) deniedColumns.add(name);
    }

    const deniedRelations = new Set<string>();
    for (const name of relationsToCheck) {
      const relation = relationsByName.get(name);
      if (isRoot && relation?.isPublished !== false) continue;
      const policy = await ensurePolicy();
      const conditionalFields = getResolvedConditionalFields(
        policy,
        'relation',
        name,
      );
      if (conditionalFields !== null) {
        hasConditionalPending = true;
        for (const field of conditionalFields) dependencies.add(field);
        continue;
      }
      const decision = decideResolvedFieldPermission(
        policy,
        'relation',
        name,
        null,
        relation?.isPublished !== false,
      );
      if (!decision.allowed) deniedRelations.add(name);
    }

    const cleanFieldList = fieldList.filter((field) => {
      const first = field.split('.').at(0) ?? '';
      const fkRel = !relationsByName.has(first)
        ? fkColumnToRelation.get(first)
        : undefined;
      return (
        !deniedColumns.has(first) &&
        !deniedRelations.has(first) &&
        (!fkRel || !deniedRelations.has(fkRel.propertyName))
      );
    });
    let cleanFields: string | string[] =
      cleanFieldList.length === 0
        ? []
        : typeof fields === 'string' || isWildcard
          ? cleanFieldList.join(',')
          : cleanFieldList;
    let cleanDeep = deep ? { ...deep } : undefined;
    if (cleanFieldList.length === 0) hasConditionalPending = true;

    if (cleanDeep) {
      for (const relation of deniedRelations) delete cleanDeep[relation];
      for (const [relationName, entry] of Object.entries(cleanDeep)) {
        if (!isRecord(entry)) continue;
        const relation = relationsByName.get(relationName);
        const targetTable = relation?.targetTableName ?? relation?.targetTable;
        if (!targetTable) continue;

        const nested = await this.stripDeniedFieldsInternal(
          {
            tableName: targetTable,
            fields: entry.fields,
            deep: entry.deep,
            context,
            enforceFieldPermission,
          },
          policyCache,
          tableCache,
        );
        if (nested.needsPostSql) hasConditionalPending = true;

        await this.assertQueryAllowedInternal(
          {
            tableName: targetTable,
            context: {
              ...context,
              $query: { filter: entry.filter, sort: entry.sort },
            },
            enforceFieldPermission,
          },
          policyCache,
          tableCache,
        );

        const cleanEntry = { ...entry };
        if (nested.fields === undefined) delete cleanEntry.fields;
        else cleanEntry.fields = nested.fields;
        if (nested.deep === undefined) delete cleanEntry.deep;
        else cleanEntry.deep = nested.deep;
        cleanDeep[relationName] = cleanEntry;
      }
    }

    if (dependencies.size > 0) {
      const internal = normalizeDynamicReadProjection({
        tableName,
        fields: [...new Set([...cleanFieldList, ...dependencies])],
        deep: cleanDeep,
        metadata: this.deps.runtimeRegistryService.requireMetadata(),
      });
      cleanFields = internal.fields ?? [];
      cleanDeep = internal.deep;
    }

    return {
      fields: cleanFields,
      deep: cleanDeep,
      needsPostSql: hasConditionalPending,
    };
  }

  async assertAggregateFieldsAllowed(
    tableName: string,
    aggregate: unknown,
    context: DynamicReadAuthorizationContext,
    enforceFieldPermission: boolean,
  ): Promise<void> {
    if (!enforceFieldPermission) return;
    if (!isRecord(aggregate)) return;
    const isRoot = context.$user?.isRootAdmin === true;
    const metadata = this.deps.runtimeRegistryService.requireMetadata();
    const table = getTableMetadata(metadata, tableName);
    if (!table) return;
    const fields = new Set<string>();
    const walkFilter = (value: unknown): void => {
      if (Array.isArray(value)) {
        value.forEach(walkFilter);
        return;
      }
      if (!isRecord(value)) return;
      for (const [key, nested] of Object.entries(value)) {
        if (key === '_and' || key === '_or' || key === '_not') {
          walkFilter(nested);
        } else if (!key.startsWith('_')) {
          fields.add(key.split('.').at(0) ?? '');
          walkFilter(nested);
        }
      }
    };
    walkFilter(aggregate.filter);
    const dimensions = Array.isArray(aggregate.dimensions)
      ? aggregate.dimensions
      : [];
    for (const dimension of dimensions) {
      if (isRecord(dimension) && typeof dimension.field === 'string')
        fields.add(dimension.field);
    }
    if (isRecord(aggregate.measures)) {
      for (const measure of Object.values(aggregate.measures)) {
        if (!isRecord(measure)) continue;
        for (const field of Object.values(measure)) {
          if (typeof field === 'string') fields.add(field);
        }
      }
    }
    if (Array.isArray(aggregate.sort)) {
      for (const sort of aggregate.sort) {
        if (isRecord(sort) && typeof sort.field === 'string')
          fields.add(sort.field);
      }
    }
    const { columnsByName, relationsByName, fkColumnToRelation } =
      this.buildTableIndex(table);
    let resolvedPolicy: TResolvedTableFieldPolicy | undefined;
    const denied: Array<{ type: 'column' | 'relation'; name: string }> = [];
    for (const field of fields) {
      const column = columnsByName.get(field);
      const fkRelation = fkColumnToRelation.get(field);
      const relation = relationsByName.get(field) ?? fkRelation;
      if (!column && !relation) continue;
      const subjects: Array<{
        type: 'column' | 'relation';
        name: string;
        isPublished: boolean;
      }> = [];
      if (column && !relationsByName.has(field)) {
        subjects.push({
          type: 'column',
          name: field,
          isPublished: column.isPublished !== false,
        });
      }
      if (relation) {
        subjects.push({
          type: 'relation',
          name: relation.propertyName,
          isPublished: relation.isPublished !== false,
        });
      }
      for (const subject of subjects) {
        if (isRoot && subject.isPublished) continue;
        resolvedPolicy ??= await resolveTableFieldPolicy(
          this.deps.runtimeRegistryService,
          context.$user,
          tableName,
          'read',
        );
        const conditional = getResolvedConditionalFields(
          resolvedPolicy,
          subject.type,
          subject.name,
        );
        if (conditional !== null) {
          throw new ForbiddenException(
            formatFieldPermissionErrorMessage({
              action: 'filter',
              tableName,
              fields: [{ type: subject.type, name: subject.name }],
            }),
          );
        }
        const decision = decideResolvedFieldPermission(
          resolvedPolicy,
          subject.type,
          subject.name,
          null,
          subject.isPublished,
        );
        if (!decision.allowed) {
          denied.push({ type: subject.type, name: subject.name });
        }
      }
    }
    if (denied.length > 0) {
      throw new ForbiddenException(
        formatFieldPermissionErrorMessage({
          action: 'filter',
          tableName,
          fields: denied,
        }),
      );
    }
  }

  private hasAnyEncryptedColumns(metadata: EnfyraMetadata): boolean {
    if (!metadata || typeof metadata !== 'object') return false;
    const cached = this.metadataHasEncryptedCache.get(metadata);
    if (cached !== undefined) return cached;
    let found = false;
    if (metadata.tables && typeof metadata.tables.values === 'function') {
      for (const table of metadata.tables.values()) {
        if (
          isRecord(table) &&
          Array.isArray((table as ReadMetadataTable).columns) &&
          (table as ReadMetadataTable).columns!.some(
            (col) => col?.isEncrypted === true,
          )
        ) {
          found = true;
          break;
        }
      }
    }
    this.metadataHasEncryptedCache.set(metadata, found);
    return found;
  }

  assertEncryptedQueryFieldsAllowed(
    tableName: string,
    filter: unknown,
    sort: string | string[] | undefined,
    deep: Record<string, ReadDeepEntry>,
  ): void {
    const metadata = this.deps.runtimeRegistryService.requireMetadata();
    if (!this.hasAnyEncryptedColumns(metadata)) return;
    this.assertEncryptedQueryFieldsWithMetadata(
      tableName,
      filter,
      sort,
      deep,
      metadata,
    );
  }

  private assertEncryptedQueryFieldsWithMetadata(
    tableName: string,
    filter: unknown,
    sort: string | string[] | undefined,
    deep: Record<string, ReadDeepEntry>,
    metadata: EnfyraMetadata,
  ): void {
    this.assertEncryptedFilterFields(tableName, filter, metadata);
    this.assertEncryptedSortFields(tableName, sort, metadata);

    const tableMetadata = getTableMetadata(metadata, tableName);
    for (const [relationName, entry] of Object.entries(deep)) {
      const relation = tableMetadata?.relations?.find(
        (item) => item.propertyName === relationName,
      );
      const targetTable = relation?.targetTableName ?? relation?.targetTable;
      if (!targetTable || !entry) continue;
      this.assertEncryptedQueryFieldsWithMetadata(
        targetTable,
        entry.filter,
        getSort(entry.sort),
        entry.deep ?? {},
        metadata,
      );
    }
  }

  private assertEncryptedFilterFields(
    tableName: string,
    filter: unknown,
    metadata: EnfyraMetadata,
  ): void {
    if (!isRecord(filter)) {
      if (Array.isArray(filter)) {
        for (const item of filter) {
          this.assertEncryptedFilterFields(tableName, item, metadata);
        }
      }
      return;
    }

    const tableMetadata = getTableMetadata(metadata, tableName);
    for (const [key, value] of Object.entries(filter)) {
      if (key === '_and' || key === '_or' || key === '_not') {
        this.assertEncryptedFilterFields(tableName, value, metadata);
        continue;
      }
      if (key.startsWith('_')) continue;

      const relation = tableMetadata?.relations?.find(
        (item) => item.propertyName === key,
      );
      if (relation) {
        const targetTable = relation.targetTableName ?? relation.targetTable;
        if (targetTable) {
          this.assertEncryptedFilterFields(targetTable, value, metadata);
        }
        continue;
      }

      const column = tableMetadata?.columns?.find((item) => item.name === key);
      if (column?.isEncrypted === true) {
        throw new BadRequestException(
          `Encrypted field '${key}' on '${tableName}' cannot be used for filter.`,
        );
      }
    }
  }

  private assertEncryptedSortFields(
    tableName: string,
    sort: string | string[] | undefined,
    metadata: EnfyraMetadata,
  ): void {
    if (!sort) return;
    const tokens = Array.isArray(sort)
      ? sort
      : sort
          .split(',')
          .map((item) => item.trim())
          .filter(Boolean);

    for (const token of tokens) {
      const path = token.startsWith('-') ? token.slice(1) : token;
      if (!path || path.startsWith('_count(')) continue;

      const parts = path.split('.');
      let currentTable = tableName;
      let field = parts[0];
      for (let index = 0; index < parts.length; index++) {
        field = parts[index];
        if (index === parts.length - 1) break;
        const relation = getTableMetadata(
          metadata,
          currentTable,
        )?.relations?.find((item) => item.propertyName === field);
        if (!relation) break;
        currentTable =
          relation.targetTableName ?? relation.targetTable ?? currentTable;
      }

      const column = getTableMetadata(metadata, currentTable)?.columns?.find(
        (item) => item.name === field,
      );
      if (column?.isEncrypted === true) {
        throw new BadRequestException(
          `Encrypted field '${field}' on '${currentTable}' cannot be used for sort.`,
        );
      }
    }
  }
}
