import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import {
  DatabaseException,
  ResourceNotFoundException,
  ValidationException,
} from '../../../domain/exceptions';
import { isPolicyDeny, isPolicyPreview } from '../../../domain/policy';
import { TDynamicContext } from '../../../shared/types';
import { MongoTableHandlerService } from './mongo-table-handler-base.service';

export class MongoTableDeleteService extends MongoTableHandlerService {
  async delete(id: string | number, context?: TDynamicContext) {
    const affectedTableNames = new Set<string>();
    return await this.runWithSchemaLock(`mongo:delete:${id}`, async () => {
      this.assertNotAborted();
      try {
        const tableId = typeof id === 'string' ? new ObjectId(id) : id;
        const exists = await this.queryBuilderService.findOne({
          table: 'enfyra_table',
          where: { _id: tableId },
        });
        if (!exists) {
          throw new ResourceNotFoundException('enfyra_table', String(id));
        }
        if (exists.isSystem) {
          throw new ValidationException('Cannot delete system table', {
            tableId: id,
            tableName: exists.name,
          });
        }
        const collectionName = exists.name;
        const decision = await this.policyService.checkSchemaMigration({
          operation: 'delete',
          tableName: collectionName,
          currentUser: context?.$user,
          requestContext: context,
        });
        if (isPolicyDeny(decision)) {
          throw new ValidationException(decision.message, decision.details);
        }
        if (isPolicyPreview(decision)) {
          return { _preview: true, ...decision.details };
        }
        const { data: routes } = await this.queryBuilderService.find({
          table: 'enfyra_route',
          where: {
            mainTable: tableId,
          },
        });
        for (const route of routes) {
          await this.queryBuilderService.delete('enfyra_route', route._id);
        }
        const { data: relations } = await this.queryBuilderService.find({
          table: 'enfyra_relation',
          where: {
            sourceTable: tableId,
          },
        });
        const { data: targetRelations } = await this.queryBuilderService.find({
          table: 'enfyra_relation',
          where: {
            targetTable: tableId,
          },
        });
        const allRelations = [...relations, ...targetRelations];
        const relatedTableIds = new Map<string, ObjectId>();
        for (const rel of allRelations) {
          for (const candidate of [rel.sourceTable, rel.targetTable]) {
            const rawId =
              candidate && typeof candidate === 'object' && '_id' in candidate
                ? candidate._id
                : candidate;
            if (!rawId) continue;
            const idStr = String(rawId);
            if (idStr === String(tableId)) continue;
            if (rawId instanceof ObjectId) {
              relatedTableIds.set(idStr, rawId);
            } else if (/^[0-9a-fA-F]{24}$/.test(idStr)) {
              relatedTableIds.set(idStr, new ObjectId(idStr));
            }
          }
        }
        if (relatedTableIds.size > 0) {
          const relatedTables = await this.mongoService
            .getDb()
            .collection('enfyra_table')
            .find(
              { _id: { $in: [...relatedTableIds.values()] } },
              { projection: { name: 1 } },
            )
            .toArray();
          for (const relatedTable of relatedTables) {
            if (relatedTable?.name) {
              affectedTableNames.add(String(relatedTable.name));
            }
          }
        }
        const droppedJunctions = new Set<string>();
        for (const rel of allRelations) {
          this.assertNotAborted();
          if (rel.targetTableName) affectedTableNames.add(rel.targetTableName);
          if (rel.sourceTableName) affectedTableNames.add(rel.sourceTableName);
          if (
            rel.type === 'many-to-many' &&
            rel.junctionTableName &&
            !droppedJunctions.has(rel.junctionTableName)
          ) {
            await this.mongoSchemaMigrationService.dropJunctionCollection(
              rel.junctionTableName,
            );
            droppedJunctions.add(rel.junctionTableName);
          }
          await this.queryBuilderService.delete('enfyra_relation', rel._id);
        }
        const { data: columns } = await this.queryBuilderService.find({
          table: 'enfyra_column',
          where: {
            table: tableId,
          },
        });
        for (const col of columns) {
          this.assertNotAborted();
          await this.queryBuilderService.delete('enfyra_column', col._id);
        }
        this.assertNotAborted();
        await this.queryBuilderService.delete('enfyra_table', tableId);
        this.assertNotAborted();
        await this.mongoSchemaMigrationService.dropCollection(collectionName);
        exists.affectedTables = [...affectedTableNames];
        return exists;
      } catch (error: any) {
        this.loggingService.error('Collection deletion failed', {
          context: 'delete',
          error: error.message,
          stack: error.stack,
          tableId: id,
        });
        throw new DatabaseException(
          `Failed to delete collection: ${error.message}`,
          {
            tableId: id,
            operation: 'delete',
          },
        );
      }
    }, (context as any)?.$onLockAcquired);
  }
}
