import { BatchSummary } from '../entities/batch-run.entity';
import { JobEntity, JobStatus } from '../entities/job.entity';
import { DomainEvent } from '../events/domain-event';

export const JOB_REPOSITORY = Symbol('JOB_REPOSITORY');
export const JOB_QUEUE = Symbol('JOB_QUEUE');
export const EVENT_BUS = Symbol('EVENT_BUS');
export const CACHE_PORT = Symbol('CACHE_PORT');

export interface BulkUpsertResult {
  insertedIds: string[];
  deduplicatedCount: number;
}

export interface JobRepositoryPort {
  save(job: JobEntity): Promise<void>;
  findById(id: string): Promise<JobEntity | null>;
  findByIdempotencyKey(key: string): Promise<JobEntity | null>;
  findByIds(ids: string[]): Promise<Map<string, JobEntity>>;
  findByStatus(status: JobStatus, limit?: number): Promise<JobEntity[]>;
  bulkUpsert(jobs: JobEntity[]): Promise<BulkUpsertResult>;
  aggregateBatchSummary(batchId: string): Promise<Omit<BatchSummary, 'cacheHit'> | null>;
  getQueryCount(): number;
  resetQueryCount(): void;
}

export interface EnqueueOptions {
  priority?: number;
  delayMs?: number;
  attempts?: number;
}

export interface JobQueuePort {
  enqueue(job: JobEntity, options?: EnqueueOptions): Promise<void>;
  enqueueBulk(jobs: JobEntity[]): Promise<void>;
  getQueuedCount(): Promise<number>;
}

export interface EventBusPort {
  publish<T>(event: DomainEvent<T>): Promise<void>;
  publishBatch(events: DomainEvent[]): Promise<void>;
}

export interface CachePort {
  get<T>(key: string): Promise<T | null>;
  set<T>(key: string, value: T, ttlSeconds: number, tags?: string[]): Promise<void>;
  invalidateTag(tag: string): Promise<number>;
}
