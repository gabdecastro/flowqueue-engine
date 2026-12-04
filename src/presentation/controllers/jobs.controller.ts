import {
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Inject,
  Param,
  Post,
  Query,
} from '@nestjs/common';
import { ApiOperation, ApiTags } from '@nestjs/swagger';
import { BulkIngestJobsUseCase } from '../../application/use-cases/bulk-ingest-jobs.use-case';
import { EnqueueJobUseCase } from '../../application/use-cases/enqueue-job.use-case';
import { GetBatchSummaryUseCase } from '../../application/use-cases/get-batch-summary.use-case';
import { ReplayDlqUseCase } from '../../application/use-cases/replay-dlq.use-case';
import { JobNotFoundError } from '../../domain/errors/domain.errors';
import {
  JOB_QUEUE,
  JOB_REPOSITORY,
  JobQueuePort,
  JobRepositoryPort,
} from '../../domain/ports/ports';
import { BatchLookupJobsDto, BulkIngestDto, EnqueueJobDto } from '../dto/jobs.dto';

@ApiTags('Jobs & Queues')
@Controller('api/v1')
export class JobsController {
  constructor(
    private readonly enqueueJob: EnqueueJobUseCase,
    private readonly bulkIngest: BulkIngestJobsUseCase,
    private readonly getBatchSummary: GetBatchSummaryUseCase,
    private readonly replayDlq: ReplayDlqUseCase,
    @Inject(JOB_REPOSITORY) private readonly repository: JobRepositoryPort,
    @Inject(JOB_QUEUE) private readonly queue: JobQueuePort,
  ) {}

  @Get('health')
  @ApiOperation({ summary: 'Service liveness & queue depth telemetry' })
  public async health() {
    return {
      status: 'ok',
      service: 'flowqueue-engine',
      queuedJobs: await this.queue.getQueuedCount(),
      storageBackend: process.env.STORAGE_BACKEND ?? 'memory',
      brokerBackend: process.env.BROKER_BACKEND ?? 'memory',
      cacheBackend: process.env.CACHE_BACKEND ?? 'memory',
    };
  }

  @Post('jobs')
  @HttpCode(HttpStatus.ACCEPTED)
  @ApiOperation({ summary: 'Enqueue a single job with idempotency protection' })
  public async enqueue(
    @Body() dto: EnqueueJobDto,
    @Headers('x-correlation-id') correlationId?: string,
  ) {
    return this.enqueueJob.execute({ ...dto, correlationId });
  }

  @Get('jobs/:id')
  @ApiOperation({ summary: 'Retrieve a job by ID' })
  public async findOne(@Param('id') id: string) {
    const job = await this.repository.findById(id);
    if (!job) {
      throw new JobNotFoundError(id);
    }
    return job;
  }

  @Post('jobs/lookup')
  @HttpCode(HttpStatus.OK)
  @ApiOperation({ summary: 'Batch-load multiple jobs in a single query (N+1-free)' })
  public async batchLookup(@Body() dto: BatchLookupJobsDto) {
    return this.getBatchSummary.getJobsByIds(dto.jobIds);
  }

  @Post('batches/ingest')
  @HttpCode(HttpStatus.ACCEPTED)
  @ApiOperation({ summary: 'High-throughput chunked bulk ingestion with deduplication' })
  public async ingestBatch(
    @Body() dto: BulkIngestDto,
    @Headers('x-correlation-id') correlationId?: string,
  ) {
    return this.bulkIngest.execute({
      source: dto.source,
      items: dto.items,
      chunkSize: dto.chunkSize,
      correlationId,
    });
  }

  @Get('batches/:batchId/summary')
  @ApiOperation({ summary: 'Cached batch status aggregation with TTL and tag invalidation' })
  public async batchSummary(@Param('batchId') batchId: string) {
    return this.getBatchSummary.execute(batchId);
  }

  @Get('dlq')
  @ApiOperation({ summary: 'Inspect dead-lettered jobs awaiting manual or automated replay' })
  public async listDlq(@Query('limit') limit?: string) {
    return this.replayDlq.listDeadLettered(limit ? Number(limit) : 50);
  }

  @Post('dlq/:id/replay')
  @HttpCode(HttpStatus.ACCEPTED)
  @ApiOperation({ summary: 'Replay a dead-lettered job back into the BullMQ priority queue' })
  public async replay(
    @Param('id') id: string,
    @Headers('x-correlation-id') correlationId?: string,
  ) {
    return this.replayDlq.replayJob(id, correlationId);
  }
}
