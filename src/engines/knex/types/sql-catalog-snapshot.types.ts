export interface SqlCatalogForeignKeyState {
  constraintName: string;
  columnName: string;
  targetTable: string;
  targetColumn: string;
  onDelete: string;
}

export interface CurrentDatabaseSchema {
  columns: Array<{
    name: string;
    type: string;
    isNullable: boolean;
    defaultValue: any;
    enumValues?: string[] | null;
  }>;
  foreignKeys: Array<{
    column: string;
    references: string;
    referencesTable: string;
  }>;
  uniques: Array<{ name: string; columns: string[] }>;
  indexes: Array<{ name: string; columns: string[] }>;
}

export interface SqlCatalogSnapshot {
  tables: Set<string>;
  allColumnNames: Map<string, Set<string>>;
  schemas: Map<string, CurrentDatabaseSchema>;
  foreignKeys: Map<string, SqlCatalogForeignKeyState[]>;
  primaryKeys: Map<string, string[]>;
}
