import { Logger } from '../../../shared/logger';
import { ObjectId } from '../../../shared/utils/mongo-object-id.util';
import { MongoService } from '../../../engines/mongo';

export class MongoMetadataSnapshotService {
  private readonly logger = new Logger(MongoMetadataSnapshotService.name);
  private readonly mongoService: MongoService;

  constructor(deps: { mongoService: MongoService }) {
    this.mongoService = deps.mongoService;
  }

  async getFullTableMetadata(tableId: any): Promise<any> {
    const queryId =
      typeof tableId === 'string' ? new ObjectId(tableId) : tableId;

    const db = this.mongoService.getDb();
    const normalize = (doc: any) => {
      if (!doc) return doc;
      const normalized: any = {};
      for (const [key, value] of Object.entries(doc)) {
        if (value instanceof ObjectId) {
          normalized[key] = value.toString();
        } else if (value instanceof Date) {
          normalized[key] = value.toISOString();
        } else {
          normalized[key] = value;
        }
      }
      return normalized;
    };

    const rawTable = await db
      .collection('enfyra_table')
      .findOne({ _id: queryId });
    if (!rawTable) return null;
    const table = normalize(rawTable);

    if (table.uniques && typeof table.uniques === 'string') {
      try {
        table.uniques = JSON.parse(table.uniques);
      } catch (e: any) {
        table.uniques = [];
      }
    }
    if (table.indexes && typeof table.indexes === 'string') {
      try {
        table.indexes = JSON.parse(table.indexes);
      } catch (e: any) {
        table.indexes = [];
      }
    }
    const rawColumns = await db
      .collection('enfyra_column')
      .find({ table: queryId })
      .toArray();
    const columns = rawColumns.map(normalize);
    table.columns = columns;
    for (const col of table.columns) {
      if (col.defaultValue && typeof col.defaultValue === 'string') {
        try {
          col.defaultValue = JSON.parse(col.defaultValue);
        } catch (e: any) {}
      }
      if (col.options && typeof col.options === 'string') {
        try {
          col.options = JSON.parse(col.options);
        } catch (e: any) {}
      }
    }
    const rawRelations = await db
      .collection('enfyra_relation')
      .find({ sourceTable: queryId })
      .toArray();
    const relations = rawRelations.map(normalize);
    table.relations = relations;
    return table;
  }

  async captureRawMetadataSnapshot(tableId: any): Promise<{
    table: any;
    columns: any[];
    relations: any[];
    inverseRelations: any[];
  }> {
    const db = this.mongoService.getDb();
    const oid = typeof tableId === 'string' ? new ObjectId(tableId) : tableId;
    const sourceRelations = await db
      .collection('enfyra_relation')
      .find({ sourceTable: oid })
      .toArray();
    const owningRelIds = sourceRelations
      .filter((r: any) => !r.mappedBy)
      .map((r: any) => r._id);
    const inverseRelations =
      owningRelIds.length > 0
        ? await db
            .collection('enfyra_relation')
            .find({ mappedBy: { $in: owningRelIds } })
            .toArray()
        : [];
    return {
      table: await db.collection('enfyra_table').findOne({ _id: oid }),
      columns: await db
        .collection('enfyra_column')
        .find({ table: oid })
        .toArray(),
      relations: sourceRelations,
      inverseRelations,
    };
  }

  async restoreMetadataFromSnapshot(
    snapshot: {
      table: any;
      columns: any[];
      relations: any[];
      inverseRelations: any[];
    },
    tableId: any,
  ): Promise<void> {
    const db = this.mongoService.getDb();
    const oid = typeof tableId === 'string' ? new ObjectId(tableId) : tableId;
    this.logger.warn(
      `Restoring metadata from snapshot for table ${snapshot.table?.name} (${oid})`,
    );

    if (snapshot.table) {
      await db
        .collection('enfyra_table')
        .replaceOne({ _id: oid }, snapshot.table, { upsert: true });
    }

    await db.collection('enfyra_column').deleteMany({ table: oid });
    if (snapshot.columns && snapshot.columns.length > 0) {
      await db.collection('enfyra_column').insertMany(snapshot.columns);
    }

    const preRestoreSourceRels = await db
      .collection('enfyra_relation')
      .find({ sourceTable: oid })
      .toArray();
    const preRestoreOwningIds = preRestoreSourceRels
      .filter((r: any) => !r.mappedBy)
      .map((r: any) => r._id);
    await db.collection('enfyra_relation').deleteMany({ sourceTable: oid });
    if (snapshot.relations && snapshot.relations.length > 0) {
      await db.collection('enfyra_relation').insertMany(snapshot.relations);
    }

    const snapshotOwningIds = (snapshot.relations || [])
      .filter((r: any) => !r.mappedBy)
      .map((r: any) => r._id);
    const allOwningIds = [...new Set([
      ...preRestoreOwningIds.map(String),
      ...snapshotOwningIds.map(String),
    ])].map((id) => new ObjectId(id));
    if (allOwningIds.length > 0) {
      const currentInverse = await db
        .collection('enfyra_relation')
        .find({ mappedBy: { $in: allOwningIds } })
        .toArray();
      const snapshotInverseIds = new Set<string>(
        (snapshot.inverseRelations || []).map((r: any) => String(r._id)),
      );
      for (const inv of currentInverse) {
        if (!snapshotInverseIds.has(String(inv._id))) {
          await db
            .collection('enfyra_relation')
            .deleteOne({ _id: inv._id });
          this.logger.warn(
            `Cleaned up auto-created inverse relation ${inv.propertyName} (${inv._id})`,
          );
        }
      }
    }

    for (const invRel of snapshot.inverseRelations || []) {
      const exists = await db
        .collection('enfyra_relation')
        .findOne({ _id: invRel._id });
      if (!exists) {
        await db.collection('enfyra_relation').insertOne(invRel);
        this.logger.warn(
          `Restored inverse relation ${invRel.propertyName} (${invRel._id})`,
        );
      }
    }

    this.logger.warn(
      `Metadata restore completed for table ${snapshot.table?.name}`,
    );
  }
}
