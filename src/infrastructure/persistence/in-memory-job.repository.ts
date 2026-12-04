import { BatchSummary } from '../../domain/entities/batch-run.entity';
import { JobEntity, JobStatus } from '../../domain/entities/job.entity';
import { BulkUpsertResult, JobRepositoryPort } from '../../domain/ports/ports';

export class InMemoryJobRepository implements JobRepositoryPort {
  private readonly jobs = new Map<string, JobEntity>();
  private readonly idempotencyIndex = new Map<string, string>();
  private queryCount = 0;

  public async save(job: JobEntity): Promise<void> {
    this.queryCount += 1;
    this.jobs.set(job.id, job);
    this.idempotencyIndex.set(job.idempotencyKey, job.id);
  }

  public async findById(id: string): Promise<JobEntity | null> {
    this.queryCount += 1;
    return this.jobs.get(id) ?? null;
  }

  public async findByIdempotencyKey(key: string): Promise<JobEntity | null> {
    this.queryCount += 1;
    const id = this.idempotencyIndex.get(key);
    return id ? (this.jobs.get(id) ?? null) : null;
  }

  public async findByIds(ids: string[]): Promise<Map<string, JobEntity>> {
    this.queryCount += 1;
    const result = new Map<string, JobEntity>();
    for (const id of ids) {
      const job = this.jobs.get(id);
      if (job) {
        result.set(id, job);
      }
    }
    return result;
  }

  public async findByStatus(status: JobStatus, limit = 50): Promise<JobEntity[]> {
    this.queryCount += 1;
    const matches: JobEntity[] = [];
    for (const job of this.jobs.values()) {
      if (job.status === status) {
        matches.push(job);
        if (matches.length >= limit) {
          break;
        }
      }
    }
    return matches;
  }

  public async bulkUpsert(jobs: JobEntity[]): Promise<BulkUpsertResult> {
    this.queryCount += 1;
    const insertedIds: string[] = [];
    let deduplicatedCount = 0;

    for (const job of jobs) {
      if (this.idempotencyIndex.has(job.idempotencyKey)) {
        deduplicatedCount += 1;
        continue;
      }
      this.jobs.set(job.id, job);
      this.idempotencyIndex.set(job.idempotencyKey, job.id);
      insertedIds.push(job.id);
    }

    return { insertedIds, deduplicatedCount };
  }

  public async aggregateBatchSummary(
    batchId: string,
  ): Promise<Omit<BatchSummary, 'cacheHit'> | null> {
    this.queryCount += 1;
    const batchJobs = Array.from(this.jobs.values()).filter((j) => j.batchId === batchId);
    if (batchJobs.length === 0) {
      return null;
    }

    const counts: Record<JobStatus, number> = {
      QUEUED: 0,
      PROCESSING: 0,
      RETRYING: 0,
      COMPLETED: 0,
      DEAD_LETTERED: 0,
    };

    for (const job of batchJobs) {
      counts[job.status] += 1;
    }

    const total = batchJobs.length;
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
}
