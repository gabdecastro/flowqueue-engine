import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Job, Worker } from 'bullmq';
import { ProcessJobUseCase } from '../../application/use-cases/process-job.use-case';

interface BullJobPayload {
  jobId: string;
  batchId?: string;
  payload: Record<string, unknown>;
}

/**
 * Background BullMQ Worker consumer with configurable concurrency.
 * Activated in production mode when WORKER_ENABLED=true, allowing clean separation
 * between stateless HTTP API replicas and dedicated worker containers.
 */
@Injectable()
export class BullMqWorkerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(BullMqWorkerService.name);
  private worker?: Worker<BullJobPayload>;

  constructor(private readonly processJobUseCase: ProcessJobUseCase) {}

  public async onModuleInit(): Promise<void> {
    if (process.env.BROKER_BACKEND !== 'production' || process.env.WORKER_ENABLED === 'false') {
      return;
    }

    const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6379/0';
    const parsed = new URL(redisUrl);
    const concurrency = Number(process.env.WORKER_CONCURRENCY ?? 10);

    this.worker = new Worker<BullJobPayload>(
      'flowqueue-jobs',
      async (bullJob: Job<BullJobPayload>) => {
        await this.processJobUseCase.execute(bullJob.data.jobId, async (domainJob) => {
          if (domainJob.payload.simulateFailure === true) {
            throw new Error('Simulated downstream processor failure');
          }
        });
      },
      {
        concurrency,
        connection: {
          host: parsed.hostname,
          port: Number(parsed.port || 6379),
          password: parsed.password || undefined,
        },
      },
    );

    this.worker.on('failed', (job, err) => {
      this.logger.warn(`BullMQ job ${job?.id ?? 'unknown'} failed: ${err.message}`);
    });
  }

  public async onModuleDestroy(): Promise<void> {
    await this.worker?.close();
  }
}
