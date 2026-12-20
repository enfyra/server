import { bootstrapSourceArtifacts } from '../../../data';
import { validateBootstrapDataFiles } from '../../../domain/bootstrap/utils/bootstrap-data-validator.util';
import { setBootstrapSnapshot } from '../../../domain/bootstrap/utils/snapshot-meta.util';
import type {
  SchemaMigrationDef,
  VersionedDataMigration,
  VersionedSchemaMigration,
} from '../../../shared/types/schema-migration.types';
import type {
  BootstrapDataMigration,
  BootstrapDefaultData,
  BootstrapDefinition,
  BootstrapSnapshot,
  BootstrapSourceArtifacts,
} from '../types';
import { applyDataMigrationMetadataTargets } from '../utils/data-migration-target.util';
import { validateSnapshotMigrationDefinition } from '../utils/metadata-migration.util';
import type { DatabaseConfigService } from '../../../shared/services';
import {
  resolveApplicableSchemaSteps,
  resolveDataMigration,
  resolveSchemaMigration,
} from '../../../shared/utils/versioned-migration.util';
import { compareEnfyraVersions } from '../../../shared/utils/enfyra-version.util';
import {
  toMongoTargetDataMigration,
  toMongoTargetMigration,
  toMongoTargetSnapshot,
  toSqlTargetDataMigration,
  toSqlTargetMigration,
  toSqlTargetSnapshot,
} from '../../../shared/utils/column-type.util';

/**
 * Merges record targets per table, keeping declaration order. Standing corrections
 * come first so a version step can refine the same record.
 */
function mergeRecords(
  base: Record<string, any>,
  extra: Record<string, any> | null,
): Record<string, any> {
  const merged: Record<string, any> = {};
  const append = (source: Record<string, any>) => {
    for (const [key, value] of Object.entries(source)) {
      merged[key] = [
        ...(merged[key] ?? []),
        ...(Array.isArray(value) ? value : [value]),
      ];
    }
  };
  append(base);
  if (extra) append(extra);
  return merged;
}

/**
 * Holds the backend-projected bootstrap target plus the versioned declarations that
 * carry an older database onto it. The target itself never depends on the recorded
 * version; only the declarations do, and they are resolved once at boot by
 * `resolveForVersion` before any consumer reads them.
 */

export class BootstrapDefinitionService {
  private sources: BootstrapSourceArtifacts | null;
  private readonly isMongo: boolean;
  private initialized = false;
  private sqlSnapshot: BootstrapSnapshot | null = null;
  private resolvedVersion: string | null = null;
  private definition: BootstrapDefinition | null = null;

  constructor(
    deps?: { databaseConfigService?: DatabaseConfigService },
    sources?: BootstrapSourceArtifacts,
  ) {
    this.sources = sources ?? null;
    const dbType = deps?.databaseConfigService?.getDbType();
    this.isMongo = dbType === 'mongodb';
    if (sources !== undefined) {
      this.ensureInitialized();
    }
  }

  private getSources(): BootstrapSourceArtifacts {
    if (!this.sources) {
      this.sources = bootstrapSourceArtifacts;
    }
    return this.sources!;
  }

  private ensureInitialized(): void {
    if (this.initialized) return;
    this.initialized = true;
    const sources = this.getSources();
    const sqlSnapshot = toSqlTargetSnapshot(sources.snapshot);
    this.sqlSnapshot = sqlSnapshot;

    validateSnapshotMigrationDefinition(
      sqlSnapshot,
      toSqlTargetMigration(
        resolveSchemaMigration(sources.migrations, this.oldestSourceVersion())
          .migration,
      ),
    );

    const issues = validateBootstrapDataFiles({
      snapshot: sqlSnapshot,
      defaultData: sources.defaultData,
      dataMigration: toSqlTargetDataMigration(
        this.collectDeclaredData(),
      ) as unknown as Record<string, any>,
    });
    if (issues.length > 0) {
      throw new Error(
        `Invalid bootstrap data:\n- ${issues
          .map(
            (issue) =>
              `${issue.file}:${issue.table}${issue.path ? `:${issue.path}` : ''}:${issue.field} ${issue.message}`,
          )
          .join('\n- ')}`,
      );
    }

    this.definition = this.buildDefinition(
      null,
      mergeRecords(sources.dataCorrections, null),
    );
    setBootstrapSnapshot(this.definition.snapshot);
  }

  /**
   * Selects the declarations that carry a database from its recorded version to the
   * running version. A database that predates version tracking resolves against the
   * oldest supported source. Re-resolving for the same version is a no-op.
   */
  resolveForVersion(dbVersion: unknown): BootstrapDefinition {
    this.ensureInitialized();
    const sources = this.getSources();
    const schema = resolveSchemaMigration(sources.migrations, dbVersion);
    if (this.resolvedVersion === schema.sourceVersion) return this.definition!;

    const data = resolveDataMigration(sources.dataMigrations, dbVersion);
    this.definition = this.buildDefinition(
      schema.migration,
      mergeRecords(sources.dataCorrections, data.data),
    );
    this.resolvedVersion = schema.sourceVersion;
    return this.definition;
  }

  getDefinition(): BootstrapDefinition {
    this.ensureInitialized();
    return this.definition!;
  }

  getSnapshot(): BootstrapSnapshot {
    this.ensureInitialized();
    return this.definition!.snapshot;
  }

  getMigration(): SchemaMigrationDef | null {
    this.ensureInitialized();
    return this.definition!.migration;
  }

  getApplicableSchemaSteps(): readonly VersionedSchemaMigration[] {
    this.ensureInitialized();
    const project = this.isMongo
      ? toMongoTargetMigration
      : toSqlTargetMigration;
    return resolveApplicableSchemaSteps(
      this.getSources().migrations,
      this.resolvedVersion ?? this.oldestSourceVersion(),
    ).map((step) => ({
      ...step,
      schema: project(step.schema)!,
    }));
  }

  getDefaultData(): BootstrapDefaultData {
    this.ensureInitialized();
    return this.definition!.defaultData;
  }

  getDataMigration(): BootstrapDataMigration {
    this.ensureInitialized();
    return this.definition!.dataMigration;
  }

  getDataTargetSnapshot(): BootstrapSnapshot {
    this.ensureInitialized();
    return this.definition!.dataTargetSnapshot;
  }

  getResolvedSourceVersion(): string {
    return this.resolvedVersion ?? '';
  }

  private oldestSourceVersion(): string {
    const migrations = this.getSources().migrations;
    return migrations.length === 0
      ? ''
      : migrations
          .map((step) => step.fromVersion)
          .reduce((oldest, candidate) =>
            compareEnfyraVersions(candidate, oldest) < 0 ? candidate : oldest,
          );
  }

  private collectDeclaredData(): Record<string, any> {
    const sources = this.getSources();
    return sources.dataMigrations.reduce<Record<string, any>>(
      (merged, step) => mergeRecords(merged, step.data ?? {}),
      mergeRecords(sources.dataCorrections, null),
    );
  }

  private buildDefinition(
    resolvedSchema: SchemaMigrationDef | null,
    resolvedData: Record<string, any>,
  ): BootstrapDefinition {
    const sources = this.getSources();
    const project = this.isMongo ? toMongoTargetSnapshot : toSqlTargetSnapshot;
    const projectMigration = this.isMongo
      ? toMongoTargetMigration
      : toSqlTargetMigration;
    const projectData = this.isMongo
      ? toMongoTargetDataMigration
      : toSqlTargetDataMigration;

    const dataMigration = projectData(resolvedData);

    return this.deepFreeze({
      snapshot: project(sources.snapshot),
      migration: projectMigration(resolvedSchema),
      defaultData: sources.defaultData,
      dataMigration,
      dataTargetSnapshot: project(
        applyDataMigrationMetadataTargets(sources.snapshot, dataMigration),
      ),
    });
  }

  private deepFreeze<T>(value: T): T {
    if (!value || typeof value !== 'object' || Object.isFrozen(value)) {
      return value;
    }
    for (const nested of Object.values(value as Record<string, unknown>)) {
      this.deepFreeze(nested);
    }
    return Object.freeze(value);
  }
}
