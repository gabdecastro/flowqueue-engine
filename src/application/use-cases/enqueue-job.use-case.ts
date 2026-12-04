import { Inject, Injectable } from '@nestjs/common';
import { JobEntity, JobPriority } from '../../domain/entities/job.entity';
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

export interface EnqueueJobInput {
  type: string;
  idempotencyKey: string;
  payload: Record<string, unknown>;
  priority?: JobPriority;
  maxAttempts?: number;
  batchId?: string;
  correlationId?: string;
}

export interface EnqueueJobOutput {
  job: JobEntity;
  deduplicated: boolean;
}

@Injectable()
export class EnqueueJobUseCase {
  constructor(
    @Inject(JOB_REPOSITORY) private readonly repository: JobRepositoryPort,
    @Inject(JOB_QUEUE) private readonly queue: JobQueuePort,
    @Inject(EVENT_BUS) private readonly eventBus: EventBusPort,
    @Inject(CACHE_PORT) private readonly cache: CachePort,
  ) {}

  public async execute(input: EnqueueJobInput): Promise<EnqueueJobOutput> {
    const existing = await this.repository.findByIdempotencyKey(input.idempotencyKey);
    if (existing) {
      return { job: existing, deduplicated: true };
    }

    const job = new JobEntity({
      type: input.type,
      idempotencyKey: input.idempotencyKey,
      payload: input.payload,
      priority: input.priority,
      maxAttempts: input.maxAttempts,
      batchId: input.batchId,
    });

    await this.repository.save(job);
    await this.queue.enqueue(job, {
      priority: job.priorityScore(),
      attempts: job.maxAttempts,
    });

    await this.eventBus.publish(
      buildDomainEvent(
        'job.enqueued',
        { jobId: job.id, type: job.type, priority: job.priority, batchId: job.batchId },
        input.correlationId,
      ),
    );

    if (job.batchId) {
      await this.cache.invalidateTag(`batch:${job.batchId}`);
    }

    return { job, deduplicated: false };
  }
}
