import { Queue } from 'bullmq';
import { JobEntity } from '../../domain/entities/job.entity';
import { EnqueueOptions, JobQueuePort } from '../../domain/ports/ports';

/**
 * BullMQ + Redis job queue adapter supporting priority scheduling,
 * delayed exponential retries, and pipelined bulk enqueueing (`addBulk`).
 */
export class BullMqQueueAdapter implements JobQueuePort {
  private readonly queue: Queue;

  constructor(redisUrl: string, queueName = 'flowqueue-jobs') {
    const parsed = new URL(redisUrl);
    this.queue = new Queue(queueName, {
      connection: {
        host: parsed.hostname,
        port: Number(parsed.port || 6379),
        password: parsed.password || undefined,
      },
      defaultJobOptions: {
        removeOnComplete: { count: 1000 },
        removeOnFail: { count: 5000 },
      },
    });
  }

  public async enqueue(job: JobEntity, options?: EnqueueOptions): Promise<void> {
    await this.queue.add(
      job.type,
      { jobId: job.id, batchId: job.batchId, payload: job.payload },
      {
        jobId: `${job.id}:attempt:${job.attempts}`,
        priority: options?.priority ?? job.priorityScore(),
        delay: options?.delayMs ?? 0,
        attempts: options?.attempts ?? job.maxAttempts,
      },
    );
  }

  public async enqueueBulk(jobs: JobEntity[]): Promise<void> {
    if (jobs.length === 0) {
      return;
    }

    await this.queue.addBulk(
      jobs.map((job) => ({
        name: job.type,
        data: { jobId: job.id, batchId: job.batchId, payload: job.payload },
        opts: {
          jobId: `${job.id}:attempt:${job.attempts}`,
          priority: job.priorityScore(),
          attempts: job.maxAttempts,
        },
      })),
    );
  }

  public async getQueuedCount(): Promise<number> {
    const counts = await this.queue.getJobCounts('waiting', 'delayed', 'active');
    return (counts.waiting ?? 0) + (counts.delayed ?? 0) + (counts.active ?? 0);
  }

  public async close(): Promise<void> {
    await this.queue.close();
  }
}
