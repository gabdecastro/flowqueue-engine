import { Inject, Injectable } from '@nestjs/common';
import { JobEntity } from '../../domain/entities/job.entity';
import { JobNotFoundError } from '../../domain/errors/domain.errors';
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
import { RetryPolicyService } from '../../domain/services/retry-policy.service';

export type JobHandlerFn = (job: JobEntity) => Promise<void>;

@Injectable()
export class ProcessJobUseCase {
  private readonly retryPolicy = new RetryPolicyService();

  constructor(
    @Inject(JOB_REPOSITORY) private readonly repository: JobRepositoryPort,
    @Inject(JOB_QUEUE) private readonly queue: JobQueuePort,
    @Inject(EVENT_BUS) private readonly eventBus: EventBusPort,
    @Inject(CACHE_PORT) private readonly cache: CachePort,
  ) {}

  public async execute(
    jobId: string,
    handler: JobHandlerFn,
    correlationId?: string,
  ): Promise<JobEntity> {
    const job = await this.repository.findById(jobId);
    if (!job) {
      throw new JobNotFoundError(jobId);
    }

    job.markProcessing();
    await this.repository.save(job);

    try {
      await handler(job);
      job.markCompleted();
      await this.repository.save(job);

      await this.eventBus.publish(
        buildDomainEvent(
          'job.completed',
          { jobId: job.id, type: job.type, attempts: job.attempts, batchId: job.batchId },
          correlationId,
        ),
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const retryDelayMs = this.retryPolicy.computeDelayMs(job.attempts, job.maxAttempts);

      job.markFailure(message, retryDelayMs);
      await this.repository.save(job);

      if (job.status === 'RETRYING' && retryDelayMs !== null) {
        await this.queue.enqueue(job, {
          priority: job.priorityScore(),
          delayMs: retryDelayMs,
          attempts: job.maxAttempts,
        });
        await this.eventBus.publish(
          buildDomainEvent(
            'job.retrying',
            {
              jobId: job.id,
              attempts: job.attempts,
              retryDelayMs,
              error: message,
            },
            correlationId,
          ),
        );
      } else {
        await this.eventBus.publish(
          buildDomainEvent(
            'job.dead_lettered',
            {
              jobId: job.id,
              type: job.type,
              attempts: job.attempts,
              error: message,
            },
            correlationId,
          ),
        );
      }
    }

    if (job.batchId) {
      await this.cache.invalidateTag(`batch:${job.batchId}`);
    }

    return job;
  }
}
