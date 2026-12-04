import { Inject, Injectable } from '@nestjs/common';
import { JobEntity } from '../../domain/entities/job.entity';
import { InvalidJobStateError, JobNotFoundError } from '../../domain/errors/domain.errors';
import { buildDomainEvent } from '../../domain/events/domain-event';
import {
  CACHE_PORT,
  CachePort,
  EVENT_BUS,
  EventBusPort,
  JOB_QUEUE,
  JOB_REPOSITORY,
  JobQueuePort,
  JobRepositoryPort,
} from '../../domain/ports/ports';

@Injectable()
export class ReplayDlqUseCase {
  constructor(
    @Inject(JOB_REPOSITORY) private readonly repository: JobRepositoryPort,
    @Inject(JOB_QUEUE) private readonly queue: JobQueuePort,
    @Inject(EVENT_BUS) private readonly eventBus: EventBusPort,
    @Inject(CACHE_PORT) private readonly cache: CachePort,
  ) {}

  public async replayJob(jobId: string, correlationId?: string): Promise<JobEntity> {
    const job = await this.repository.findById(jobId);
    if (!job) {
      throw new JobNotFoundError(jobId);
    }
    if (job.status !== 'DEAD_LETTERED') {
      throw new InvalidJobStateError(
        `Job '${jobId}' cannot be replayed from status '${job.status}'. Only DEAD_LETTERED jobs can be replayed.`,
      );
    }

    job.resetForReplay();
    await this.repository.save(job);
    await this.queue.enqueue(job, { priority: job.priorityScore(), attempts: job.maxAttempts });

    await this.eventBus.publish(
      buildDomainEvent('job.replayed', { jobId: job.id, batchId: job.batchId }, correlationId),
    );

    if (job.batchId) {
      await this.cache.invalidateTag(`batch:${job.batchId}`);
    }

    return job;
  }

  public async listDeadLettered(limit = 50): Promise<JobEntity[]> {
    return this.repository.findByStatus('DEAD_LETTERED', limit);
  }
}
