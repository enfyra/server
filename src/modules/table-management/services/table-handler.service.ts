import { Logger } from '../../../shared/logger';
import type { SqlTableHandlerService } from './sql-table-handler.service';
import type { MongoTableHandlerService } from './mongo-table-handler.service';
import type { TCreateTableBody } from '../types/table-handler.types';
import type { TDynamicContext } from '../../../shared/types';
import { DatabaseConfigService } from '../../../shared/services';

export class TableHandlerService {
  private logger = new Logger(TableHandlerService.name);
  private readonly deps: {
    sqlTableHandlerService: SqlTableHandlerService;
    mongoTableHandlerService: MongoTableHandlerService;
    databaseConfigService: DatabaseConfigService;
  };
  private readonly databaseConfigService: DatabaseConfigService;

  constructor(deps: {
    sqlTableHandlerService: SqlTableHandlerService;
    mongoTableHandlerService: MongoTableHandlerService;
    databaseConfigService: DatabaseConfigService;
  }) {
    this.deps = deps;
    this.databaseConfigService = deps.databaseConfigService;
  }

  private getHandler() {
    if (this.databaseConfigService.isMongoDb()) {
      return this.deps.mongoTableHandlerService;
    }

    return this.deps.sqlTableHandlerService;
  }

  async createTable(body: TCreateTableBody, context?: TDynamicContext) {
    return this.getHandler().createTable(body, context);
  }

  async updateTable(
    id: string | number,
    body: TCreateTableBody,
    context?: TDynamicContext,
  ) {
    return this.getHandler().updateTable(id, body, context);
  }

  async delete(id: string | number, context?: TDynamicContext) {
    return this.getHandler().delete(id, context);
  }
}
