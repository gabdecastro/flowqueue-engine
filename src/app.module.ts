import { Module, OnModuleDestroy, OnModuleInit, Inject } from '@nestjs/common';
import { BulkIngestJobsUseCase } from './application/use-cases/bulk-ingest-jobs.use-case';
import { EnqueueJobUseCase } from './application/use-cases/enqueue-job.use-case';
import { GetBatchSummaryUseCase } from './application/use-cases/get-batch-summary.use-case';
import { ProcessJobUseCase } from './application/use-cases/process-job.use-case';
import { ReplayDlqUseCase } from './application/use-cases/replay-dlq.use-case';
import {
  CACHE_PORT,
  EVENT_BUS,
  JOB_QUEUE,
  JOB_REPOSITORY,
} from './domain/ports/ports';
import { InMemoryCacheAdapter } from './infrastructure/cache/in-memory-cache.adapter';
import { RedisCacheAdapter } from './infrastructure/cache/redis-cache.adapter';
import { BullMqQueueAdapter } from './infrastructure/messaging/bullmq-queue.adapter';
import { BullMqWorkerService } from './infrastructure/messaging/bullmq-worker.service';
import {
  InMemoryEventBus,
  InMemoryJobQueue,
} from './infrastructure/messaging/in-memory-brokers';
import { RabbitMqEventBusAdapter } from './infrastructure/messaging/rabbitmq-event-bus.adapter';
import { InMemoryJobRepository } from './infrastructure/persistence/in-memory-job.repository';
import { MongoJobRepository } from './infrastructure/persistence/mongo-job.repository';
import { JobsController } from './presentation/controllers/jobs.controller';

@Module({
  controllers: [JobsController],
  providers: [
    {
      provide: JOB_REPOSITORY,
      useFactory: () => {
        if (process.env.STORAGE_BACKEND === 'production') {
          return new MongoJobRepository(
            process.env.MONGODB_URI ?? 'mongodb://localhost:27017/flowqueue',
          );
        }
        return new InMemoryJobRepository();
      },
    },
    {
      provide: JOB_QUEUE,
      useFactory: () => {
        if (process.env.BROKER_BACKEND === 'production') {
          return new BullMqQueueAdapter(process.env.REDIS_URL ?? 'redis://localhost:6379/0');
        }
        return new InMemoryJobQueue();
      },
    },
    {
      provide: EVENT_BUS,
      useFactory: () => {
        if (process.env.BROKER_BACKEND === 'production') {
          return new RabbitMqEventBusAdapter(
            process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672',
          );
        }
        return new InMemoryEventBus();
      },
    },
    {
      provide: CACHE_PORT,
      useFactory: () => {
        if (process.env.CACHE_BACKEND === 'production') {
          return new RedisCacheAdapter(process.env.REDIS_URL ?? 'redis://localhost:6379/0');
        }
        return new InMemoryCacheAdapter();
      },
    },
    EnqueueJobUseCase,
    ProcessJobUseCase,
    ReplayDlqUseCase,
    BulkIngestJobsUseCase,
    GetBatchSummaryUseCase,
    BullMqWorkerService,
  ],
})
export class AppModule implements OnModuleInit, OnModuleDestroy {
  constructor(
    @Inject(JOB_REPOSITORY) private readonly repository: unknown,
    @Inject(EVENT_BUS) private readonly eventBus: unknown,
    @Inject(JOB_QUEUE) private readonly queue: unknown,
    @Inject(CACHE_PORT) private readonly cache: unknown,
  ) {}

  public async onModuleInit(): Promise<void> {
    if (this.repository instanceof MongoJobRepository) {
      await this.repository.connect();
    }
    if (this.eventBus instanceof RabbitMqEventBusAdapter) {
      await this.eventBus.connect();
    }
  }

  public async onModuleDestroy(): Promise<void> {
    if (this.repository instanceof MongoJobRepository) {
      await this.repository.disconnect();
    }
    if (this.eventBus instanceof RabbitMqEventBusAdapter) {
      await this.eventBus.close();
    }
    if (this.queue instanceof BullMqQueueAdapter) {
      await this.queue.close();
    }
    if (this.cache instanceof RedisCacheAdapter) {
      await this.cache.close();
    }
  }
}
