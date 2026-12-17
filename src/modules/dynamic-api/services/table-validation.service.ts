import { BadRequestException } from '../../../domain/exceptions';
import { QueryBuilderService } from '@enfyra/kernel';

export class DynamicApiTableValidationService {
  private readonly queryBuilderService: QueryBuilderService;

  constructor(deps: { queryBuilderService: QueryBuilderService }) {
    this.queryBuilderService = deps.queryBuilderService;
  }

  async assertTableValid({
    operation,
    tableName,
    tableMetadata,
  }: {
    operation: 'create' | 'update' | 'delete';
    tableName: string;
    tableMetadata: any;
  }) {
    if (!tableMetadata) {
      return;
    }

    if (tableMetadata.isSingleRecord) {
      await this.assertSingleRecordRule(operation, tableName, tableMetadata);
    }
  }

  private async assertSingleRecordRule(
    operation: 'create' | 'update' | 'delete',
    tableName: string,
    _tableMetadata: any,
  ) {
    if (operation === 'update') {
      return;
    }

    if (operation === 'delete') {
      throw new BadRequestException(
        `Cannot delete record: table '${tableName}' is a single-record table. Use update instead.`,
      );
    }

    const idField =
      typeof this.queryBuilderService.getPkField === 'function'
        ? this.queryBuilderService.getPkField()
        : 'id';
    const { data: existingResult } = await this.queryBuilderService.find({
      table: tableName,
      fields: [idField],
      limit: 1,
      unordered: true,
    });
    if ((existingResult?.length ?? 0) > 0) {
      throw new BadRequestException(
        `Cannot create new record: table '${tableName}' is a single-record table and already has a record. Use update instead.`,
      );
    }
  }
}
