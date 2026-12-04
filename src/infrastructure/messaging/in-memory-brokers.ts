import { JobEntity } from '../../domain/entities/job.entity';
import { DomainEvent } from '../../domain/events/domain-event';
import { EnqueueOptions, EventBusPort, JobQueuePort } from '../../domain/ports/ports';

export interface QueuedRecord {
  jobId: string;
  type: string;
  priority: number;
  delayMs: number;
  enqueuedAt: Date;
}

export class InMemoryJobQueue implements JobQueuePort {
  public readonly items: QueuedRecord[] = [];

  public async enqueue(job: JobEntity, options?: EnqueueOptions): Promise<void> {
    this.items.push({
      jobId: job.id,
      type: job.type,
      priority: options?.priority ?? job.priorityScore(),
      delayMs: options?.delayMs ?? 0,
      enqueuedAt: new Date(),
    });
  }

  public async enqueueBulk(jobs: JobEntity[]): Promise<void> {
    for (const job of jobs) {
      await this.enqueue(job);
    }
  }

  public async getQueuedCount(): Promise<number> {
    return this.items.length;
  }
}

export class InMemoryEventBus implements EventBusPort {
  public readonly events: DomainEvent[] = [];

  public async publish<T>(event: DomainEvent<T>): Promise<void> {
    this.events.push(event as DomainEvent);
  }

  public async publishBatch(events: DomainEvent[]): Promise<void> {
    this.events.push(...events);
  }
}
