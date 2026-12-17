export interface PgForeignKeyInfo {
  constraintName: string;
  columnName: string;
  targetTable: string;
  targetColumn: string;
  onDelete: string;
  onUpdate: string;
}

export interface PgPrimaryKeyColumnInfo {
  constraintName: string;
  columnName: string;
}
