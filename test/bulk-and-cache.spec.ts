import { BulkIngestJobsUseCase } from '../src/application/use-cases/bulk-ingest-jobs.use-case';
import { GetBatchSummaryUseCase } from '../src/application/use-cases/get-batch-summary.use-case';
import { ProcessJobUseCase } from '../src/application/use-cases/process-job.use-case';
import { InMemoryCacheAdapter } from '../src/infrastructure/cache/in-memory-cache.adapter';
import {
  InMemoryEventBus,
  InMemoryJobQueue,
} from '../src/infrastructure/messaging/in-memory-brokers';
import { InMemoryJobRepository } from '../src/infrastructure/persistence/in-memory-job.repository';

describe('High-Throughput Bulk Ingestion, Cache Invalidation, and N+1 Regression', () => {
  let repo: InMemoryJobRepository;
  let queue: InMemoryJobQueue;
  let bus: InMemoryEventBus;
  let cache: InMemoryCacheAdapter;
  let bulkIngest: BulkIngestJobsUseCase;
  let batchSummary: GetBatchSummaryUseCase;
  let processJob: ProcessJobUseCase;

  beforeEach(() => {
    repo = new InMemoryJobRepository();
    queue = new InMemoryJobQueue();
    bus = new InMemoryEventBus();
    cache = new InMemoryCacheAdapter();
    bulkIngest = new BulkIngestJobsUseCase(repo, queue, bus, cache);
    batchSummary = new GetBatchSummaryUseCase(repo, cache);
    processJob = new ProcessJobUseCase(repo, queue, bus, cache);
  });

  it('chunks 1,250 items with duplicates into 3 bulkWrite batches and caches summary', async () => {
    const items = Array.from({ length: 1200 }, (_, i) => ({
      type: 'tax.import',
      idempotencyKey: `cnpj-${i}`,
      payload: { index: i },
    }));
    // Add 50 duplicate records
    for (let i = 0; i < 50; i += 1) {
      items.push({
        type: 'tax.import',
        idempotencyKey: `cnpj-${i}`,
        payload: { index: i },
      });
    }

    const batch = await bulkIngest.execute({
      source: 'receita-federal-dump',
      items,
      chunkSize: 500,
    });

    expect(batch.totalRequested).toBe(1250);
    expect(batch.insertedCount).toBe(1200);
    expect(batch.deduplicatedCount).toBe(50);
    expect(batch.chunksProcessed).toBe(3);
    expect(await queue.getQueuedCount()).toBe(1200);

    // First summary call hits repository, second hits Redis/memory cache
    const firstSummary = await batchSummary.execute(batch.id);
    expect(firstSummary.cacheHit).toBe(false);
    expect(firstSummary.total).toBe(1200);
    expect(firstSummary.queued).toBe(1200);

    const secondSummary = await batchSummary.execute(batch.id);
    expect(secondSummary.cacheHit).toBe(true);

    // Completing one job must invalidate the cached batch summary
    const firstJobId = queue.items[0].jobId;
    await processJob.execute(firstJobId, async () => {});

    const refreshedSummary = await batchSummary.execute(batch.id);
    expect(refreshedSummary.cacheHit).toBe(false);
    expect(refreshedSummary.completed).toBe(1);
    expect(refreshedSummary.queued).toBe(1199);
  });

  it('eliminates N+1 queries when looking up 100 jobs in a single batch call', async () => {
    const items = Array.from({ length: 100 }, (_, i) => ({
      type: 'report.generate',
      idempotencyKey: `report-${i}`,
      payload: { row: i },
    }));

    await bulkIngest.execute({ source: 'reporting', items, chunkSize: 100 });
    const jobIds = queue.items.map((q) => q.jobId);

    repo.resetQueryCount();
    const jobs = await batchSummary.getJobsByIds(jobIds);

    expect(jobs).toHaveLength(100);
    // Regression guard: must execute exactly 1 batch $in query, never 100 queries.
    expect(repo.getQueryCount()).toBe(1);
  });
});
