import { Inject, Injectable } from '@nestjs/common';
import { BatchSummary } from '../../domain/entities/batch-run.entity';
import { JobEntity } from '../../domain/entities/job.entity';
import { BatchNotFoundError } from '../../domain/errors/domain.errors';
import {
  CACHE_PORT,
  CachePort,
  JOB_REPOSITORY,
  JobRepositoryPort,
} from '../../domain/ports/ports';

@Injectable()
export class GetBatchSummaryUseCase {
  private readonly ttlSeconds = Number(process.env.CACHE_TTL_SECONDS ?? 60);

  constructor(
    @Inject(JOB_REPOSITORY) private readonly repository: JobRepositoryPort,
    @Inject(CACHE_PORT) private readonly cache: CachePort,
  ) {}

  public async execute(batchId: string): Promise<BatchSummary> {
    const cacheKey = `batch:summary:${batchId}`;
    const cached = await this.cache.get<Omit<BatchSummary, 'cacheHit'>>(cacheKey);
    if (cached) {
      return { ...cached, cacheHit: true };
    }

    const summary = await this.repository.aggregateBatchSummary(batchId);
    if (!summary) {
      throw new BatchNotFoundError(batchId);
    }

    await this.cache.set(cacheKey, summary, this.ttlSeconds, [`batch:${batchId}`]);
    return { ...summary, cacheHit: false };
  }

  /**
   * Batch-fetches multiple jobs in a single $in query to eliminate N+1 read patterns.
   */
  public async getJobsByIds(jobIds: string[]): Promise<JobEntity[]> {
    const uniqueIds = Array.from(new Set(jobIds));
    if (uniqueIds.length === 0) {
      return [];
    }
    const foundMap = await this.repository.findByIds(uniqueIds);
    return uniqueIds
      .map((id) => foundMap.get(id))
      .filter((job): job is JobEntity => job !== undefined);
  }
}
