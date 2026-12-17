import type { RuntimeRegistryService } from '../../cache';
import { isGeneratedScriptPersistenceField } from '../../../shared/utils/script-persistence-contract.util';
import {
  coerceTemporalContractValue,
  isTemporalColumnType,
} from '../../../shared/utils/temporal-write.util';

type TableStripDescriptor = {
  validColumns: Set<string>;
  temporalColumns: Map<string, string>;
  nonUpdatableColumns: string[];
  primaryKeys: string[];
};

export class FieldStripper {
  private readonly descriptorCache = new WeakMap<
    object,
    TableStripDescriptor
  >();

  constructor(private runtimeRegistryService: RuntimeRegistryService | null) {}

  private getMetadata(): any {
    if (typeof this.runtimeRegistryService?.getMetadata === 'function') {
      return this.runtimeRegistryService.getMetadata();
    }
    return this.runtimeRegistryService?.requireMetadata?.();
  }

  private getTableDescriptor(
    tableName: string,
    tableMeta: any,
  ): TableStripDescriptor {
    const cached = this.descriptorCache.get(tableMeta);
    if (cached) {
      return cached;
    }

    const validColumns = new Set<string>();
    const temporalColumns = new Map<string, string>();
    const nonUpdatableColumns: string[] = [];
    const primaryKeys: string[] = [];

    for (const col of tableMeta.columns) {
      if (!col?.name) continue;
      validColumns.add(col.name);
      if (isTemporalColumnType(col.type)) {
        temporalColumns.set(col.name, col.type);
      }
      if (
        col.isUpdatable === false &&
        !isGeneratedScriptPersistenceField(tableName, col.name)
      ) {
        nonUpdatableColumns.push(col.name);
      }
      if (col.isPrimary === true) {
        primaryKeys.push(col.name);
      }
    }

    if (tableMeta.relations) {
      for (const rel of tableMeta.relations) {
        if (rel.foreignKeyColumn) {
          validColumns.add(rel.foreignKeyColumn);
        }
      }
    }

    const descriptor: TableStripDescriptor = {
      validColumns,
      temporalColumns,
      nonUpdatableColumns,
      primaryKeys,
    };
    this.descriptorCache.set(tableMeta, descriptor);
    return descriptor;
  }

  async stripUnknownColumns(tableName: string, data: any): Promise<any> {
    if (!tableName || !this.runtimeRegistryService) {
      return data;
    }
    const metadata = this.getMetadata();
    if (!metadata) return data;
    const tableMeta =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);
    if (!tableMeta || !tableMeta.columns) {
      return data;
    }
    const { validColumns, temporalColumns } = this.getTableDescriptor(
      tableName,
      tableMeta,
    );
    const stripped = { ...data };
    for (const key of Object.keys(stripped)) {
      if (!validColumns.has(key)) {
        delete stripped[key];
        continue;
      }
      if (temporalColumns.has(key)) {
        stripped[key] = coerceTemporalContractValue(
          stripped[key],
          temporalColumns.get(key)!,
        );
      }
    }
    delete stripped._m2mRelations;
    delete stripped._o2mRelations;
    delete stripped._o2oRelations;
    return stripped;
  }
  async stripNonUpdatableFields(tableName: string, data: any): Promise<any> {
    if (!tableName || !this.runtimeRegistryService) {
      return data;
    }
    const metadata = this.getMetadata();
    if (!metadata) return data;
    const tableMeta =
      metadata.tables?.get?.(tableName) ||
      metadata.tablesList?.find((t: any) => t.name === tableName);
    if (!tableMeta || !tableMeta.columns) {
      return data;
    }
    const stripped = { ...data };
    const { nonUpdatableColumns, primaryKeys } = this.getTableDescriptor(
      tableName,
      tableMeta,
    );
    for (const colName of nonUpdatableColumns) {
      if (Object.prototype.hasOwnProperty.call(stripped, colName)) {
        delete stripped[colName];
      }
    }
    for (const pk of primaryKeys) {
      if (Object.prototype.hasOwnProperty.call(stripped, pk)) {
        delete stripped[pk];
      }
    }
    return stripped;
  }
}
