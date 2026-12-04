import { EnqueueJobUseCase } from '../src/application/use-cases/enqueue-job.use-case';
import { ProcessJobUseCase } from '../src/application/use-cases/process-job.use-case';
import { ReplayDlqUseCase } from '../src/application/use-cases/replay-dlq.use-case';
import { InvalidJobStateError } from '../src/domain/errors/domain.errors';
import { RetryPolicyService } from '../src/domain/services/retry-policy.service';
import { InMemoryCacheAdapter } from '../src/infrastructure/cache/in-memory-cache.adapter';
import {
  InMemoryEventBus,
  InMemoryJobQueue,
} from '../src/infrastructure/messaging/in-memory-brokers';
import { InMemoryJobRepository } from '../src/infrastructure/persistence/in-memory-job.repository';

describe('Job Lifecycle, Exponential Backoff, and DLQ Replay', () => {
  let repo: InMemoryJobRepository;
  let queue: InMemoryJobQueue;
  let bus: InMemoryEventBus;
  let cache: InMemoryCacheAdapter;
  let enqueueUseCase: EnqueueJobUseCase;
  let processUseCase: ProcessJobUseCase;
  let replayUseCase: ReplayDlqUseCase;

  beforeEach(() => {
    repo = new InMemoryJobRepository();
    queue = new InMemoryJobQueue();
    bus = new InMemoryEventBus();
    cache = new InMemoryCacheAdapter();
    enqueueUseCase = new EnqueueJobUseCase(repo, queue, bus, cache);
    processUseCase = new ProcessJobUseCase(repo, queue, bus, cache);
    replayUseCase = new ReplayDlqUseCase(repo, queue, bus, cache);
  });

  it('deduplicates repeated enqueue calls using idempotencyKey', async () => {
    const first = await enqueueUseCase.execute({
      type: 'email.send',
      idempotencyKey: 'welcome-user-42',
      payload: { userId: 42 },
      priority: 'HIGH',
    });

    const second = await enqueueUseCase.execute({
      type: 'email.send',
      idempotencyKey: 'welcome-user-42',
      payload: { userId: 42 },
      priority: 'HIGH',
    });

    expect(first.deduplicated).toBe(false);
    expect(second.deduplicated).toBe(true);
    expect(second.job.id).toBe(first.job.id);
    expect(await queue.getQueuedCount()).toBe(1);
    expect(bus.events.map((e) => e.routingKey)).toEqual(['job.enqueued']);
  });

  it('retries with exponential backoff and moves to DLQ after maxAttempts, then replays', async () => {
    const { job } = await enqueueUseCase.execute({
      type: 'document.ocr',
      idempotencyKey: 'doc-999',
      payload: { documentId: '999' },
      maxAttempts: 2,
    });

    // Attempt 1 fails -> RETRYING with backoff delay
    const afterFirstFail = await processUseCase.execute(job.id, async () => {
      throw new Error('Upstream timeout');
    });
    expect(afterFirstFail.status).toBe('RETRYING');
    expect(afterFirstFail.attempts).toBe(1);
    expect(afterFirstFail.nextRunAt).not.toBeNull();

    // Attempt 2 fails -> DEAD_LETTERED
    const afterSecondFail = await processUseCase.execute(job.id, async () => {
      throw new Error('Upstream still unavailable');
    });
    expect(afterSecondFail.status).toBe('DEAD_LETTERED');
    expect(afterSecondFail.attempts).toBe(2);

    const dlqItems = await replayUseCase.listDeadLettered();
    expect(dlqItems).toHaveLength(1);
    expect(dlqItems[0].id).toBe(job.id);

    // Replay from DLQ -> QUEUED and then succeeds
    const replayed = await replayUseCase.replayJob(job.id);
    expect(replayed.status).toBe('QUEUED');
    expect(replayed.attempts).toBe(0);

    const completed = await processUseCase.execute(job.id, async () => {
      // Succeeds on replay
    });
    expect(completed.status).toBe('COMPLETED');
    expect(completed.completedAt).not.toBeNull();

    expect(bus.events.map((e) => e.routingKey)).toEqual([
      'job.enqueued',
      'job.retrying',
      'job.dead_lettered',
      'job.replayed',
      'job.completed',
    ]);

    // Cannot replay a COMPLETED job
    await expect(replayUseCase.replayJob(job.id)).rejects.toThrow(InvalidJobStateError);
  });

  it('computes bounded exponential backoff delays', () => {
    const policy = new RetryPolicyService({ baseDelayMs: 1000, maxDelayMs: 5000, jitterRatio: 0 });
    expect(policy.computeDelayMs(1, 4, () => 0.5)).toBe(1000);
    expect(policy.computeDelayMs(2, 4, () => 0.5)).toBe(2000);
    expect(policy.computeDelayMs(3, 4, () => 0.5)).toBe(4000);
    expect(policy.computeDelayMs(4, 4, () => 0.5)).toBeNull();
  });
});
