import { Inject, Injectable } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { BatchRun, createBatchRun } from '../../domain/entities/batch-run.entity';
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
import { BatchChunkerService } from '../../domain/services/batch-chunker.service';

export interface BulkJobItemInput {
  type: string;
  idempotencyKey: string;
  payload: Record<string, unknown>;
  priority?: JobPriority;
  maxAttempts?: number;
}

export interface BulkIngestInput {
  source: string;
  items: BulkJobItemInput[];
  chunkSize?: number;
  correlationId?: string;
}

/**
 * High-throughput batch ingestion use case designed for tens of thousands of records.
 * Partitions records into bounded chunks, executes MongoDB bulkWrite (ordered: false),
 * enqueues newly inserted jobs in bulk to BullMQ, and emits a single RabbitMQ summary event.
 */
@Injectable()
export class BulkIngestJobsUseCase {
  private readonly chunker = new BatchChunkerService();

  constructor(
    @Inject(JOB_REPOSITORY) private readonly repository: JobRepositoryPort,
    @Inject(JOB_QUEUE) private readonly queue: JobQueuePort,
    @Inject(EVENT_BUS) private readonly eventBus: EventBusPort,
    @Inject(CACHE_PORT) private readonly cache: CachePort,
  ) {}

  public async execute(input: BulkIngestInput): Promise<BatchRun> {
    const batchId = randomUUID();
    const chunkSize = input.chunkSize ?? Number(process.env.BULK_CHUNK_SIZE ?? 500);

    const allJobs = input.items.map(
      (item) =>
        new JobEntity({
          batchId,
          type: item.type,
          idempotencyKey: item.idempotencyKey,
          payload: item.payload,
          priority: item.priority,
          maxAttempts: item.maxAttempts,
        }),
    );

    const chunks = this.chunker.chunk(allJobs, chunkSize);
    let insertedCount = 0;
    let deduplicatedCount = 0;

    for (const chunk of chunks) {
      const result = await this.repository.bulkUpsert(chunk);
      insertedCount += result.insertedIds.length;
      deduplicatedCount += result.deduplicatedCount;

      if (result.insertedIds.length > 0) {
        const insertedSet = new Set(result.insertedIds);
        const insertedJobs = chunk.filter((j) => insertedSet.has(j.id));
        await this.queue.enqueueBulk(insertedJobs);
      }
    }

    const batchRun = createBatchRun({
      id: batchId,
      source: input.source,
      totalRequested: input.items.length,
      insertedCount,
      deduplicatedCount,
      chunksProcessed: chunks.length,
    });

    await this.eventBus.publish(
      buildDomainEvent('batch.ingested', batchRun, input.correlationId),
    );
    await this.cache.invalidateTag(`batch:${batchId}`);

    return batchRun;
  }
}
