import { Collection, Db, MongoClient } from 'mongodb';
import { BatchSummary } from '../../domain/entities/batch-run.entity';
import { JobEntity, JobPriority, JobStatus } from '../../domain/entities/job.entity';
import { BulkUpsertResult, JobRepositoryPort } from '../../domain/ports/ports';

interface JobDocument {
  _id: string;
  batchId?: string;
  type: string;
  idempotencyKey: string;
  payload: Record<string, unknown>;
  priority: JobPriority;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  lastError: string | null;
  nextRunAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
  completedAt: Date | null;
}

/**
 * Production MongoDB repository featuring:
 * - Compound indexes for high-throughput status/batch/idempotency queries
 * - Unordered bulkWrite with $setOnInsert for idempotent batch ingestion
 * - Single-query $in loading to prevent N+1 query regressions
 * - Native aggregation pipeline for O(1)-roundtrip batch summaries
 */
export class MongoJobRepository implements JobRepositoryPort {
  private client?: MongoClient;
  private db?: Db;
  private collection?: Collection<JobDocument>;
  private queryCount = 0;

  constructor(private readonly uri: string) {}

  public async connect(): Promise<void> {
    this.client = new MongoClient(this.uri, { maxPoolSize: 20 });
    await this.client.connect();
    this.db = this.client.db();
    this.collection = this.db.collection<JobDocument>('jobs');

    await Promise.all([
      this.collection.createIndex({ idempotencyKey: 1 }, { unique: true }),
      this.collection.createIndex({ batchId: 1, status: 1 }),
      this.collection.createIndex({ status: 1, createdAt: -1 }),
    ]);
  }

  public async disconnect(): Promise<void> {
    await this.client?.close();
  }

  private get col(): Collection<JobDocument> {
    if (!this.collection) {
      throw new Error('MongoJobRepository is not connected.');
    }
    return this.collection;
  }

  public async save(job: JobEntity): Promise<void> {
    this.queryCount += 1;
    await this.col.updateOne({ _id: job.id }, { $set: this.toDocument(job) }, { upsert: true });
  }

  public async findById(id: string): Promise<JobEntity | null> {
    this.queryCount += 1;
    const doc = await this.col.findOne({ _id: id });
    return doc ? this.toEntity(doc) : null;
  }

  public async findByIdempotencyKey(key: string): Promise<JobEntity | null> {
    this.queryCount += 1;
    const doc = await this.col.findOne({ idempotencyKey: key });
    return doc ? this.toEntity(doc) : null;
  }

  public async findByIds(ids: string[]): Promise<Map<string, JobEntity>> {
    this.queryCount += 1;
    const docs = await this.col.find({ _id: { $in: ids } }).toArray();
    const map = new Map<string, JobEntity>();
    for (const doc of docs) {
      map.set(doc._id, this.toEntity(doc));
    }
    return map;
  }

  public async findByStatus(status: JobStatus, limit = 50): Promise<JobEntity[]> {
    this.queryCount += 1;
    const docs = await this.col.find({ status }).sort({ createdAt: -1 }).limit(limit).toArray();
    return docs.map((d) => this.toEntity(d));
  }

  public async bulkUpsert(jobs: JobEntity[]): Promise<BulkUpsertResult> {
    if (jobs.length === 0) {
      return { insertedIds: [], deduplicatedCount: 0 };
    }

    this.queryCount += 1;
    const operations = jobs.map((job) => ({
      updateOne: {
        filter: { idempotencyKey: job.idempotencyKey },
        update: { $setOnInsert: this.toDocument(job) },
        upsert: true,
      },
    }));

    const result = await this.col.bulkWrite(operations, { ordered: false });
    const upsertedIndices = new Set(Object.keys(result.upsertedIds).map(Number));
    const insertedIds = jobs.filter((_, idx) => upsertedIndices.has(idx)).map((j) => j.id);

    return {
      insertedIds,
      deduplicatedCount: jobs.length - insertedIds.length,
    };
  }

  public async aggregateBatchSummary(
    batchId: string,
  ): Promise<Omit<BatchSummary, 'cacheHit'> | null> {
    this.queryCount += 1;
    const rows = await this.col
      .aggregate<{ _id: JobStatus; count: number }>([
        { $match: { batchId } },
        { $group: { _id: '$status', count: { $sum: 1 } } },
      ])
      .toArray();

    if (rows.length === 0) {
      return null;
    }

    const counts: Record<JobStatus, number> = {
      QUEUED: 0,
      PROCESSING: 0,
      RETRYING: 0,
      COMPLETED: 0,
      DEAD_LETTERED: 0,
    };
    for (const row of rows) {
      counts[row._id] = row.count;
    }

    const total = Object.values(counts).reduce((acc, n) => acc + n, 0);
    return {
      batchId,
      total,
      queued: counts.QUEUED,
      processing: counts.PROCESSING,
      retrying: counts.RETRYING,
      completed: counts.COMPLETED,
      deadLettered: counts.DEAD_LETTERED,
      completionRate: Number(((counts.COMPLETED / total) * 100).toFixed(2)),
    };
  }

  public getQueryCount(): number {
    return this.queryCount;
  }

  public resetQueryCount(): void {
    this.queryCount = 0;
  }

  private toDocument(job: JobEntity): JobDocument {
    return {
      _id: job.id,
      batchId: job.batchId,
      type: job.type,
      idempotencyKey: job.idempotencyKey,
      payload: job.payload,
      priority: job.priority,
      status: job.status,
      attempts: job.attempts,
      maxAttempts: job.maxAttempts,
      lastError: job.lastError,
      nextRunAt: job.nextRunAt,
      createdAt: job.createdAt,
      updatedAt: job.updatedAt,
      completedAt: job.completedAt,
    };
  }

  private toEntity(doc: JobDocument): JobEntity {
    return new JobEntity({
      id: doc._id,
      batchId: doc.batchId,
      type: doc.type,
      idempotencyKey: doc.idempotencyKey,
      payload: doc.payload,
      priority: doc.priority,
      status: doc.status,
      attempts: doc.attempts,
      maxAttempts: doc.maxAttempts,
      lastError: doc.lastError,
      nextRunAt: doc.nextRunAt,
      createdAt: doc.createdAt,
      updatedAt: doc.updatedAt,
      completedAt: doc.completedAt,
    });
  }
}
