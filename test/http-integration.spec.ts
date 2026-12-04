import { INestApplication, ValidationPipe } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import request from 'supertest';
import { AppModule } from '../src/app.module';
import { DomainExceptionFilter } from '../src/presentation/filters/domain-exception.filter';

describe('FlowQueue HTTP Integration (NestJS)', () => {
  let app: INestApplication;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    app = moduleRef.createNestApplication();
    app.useGlobalPipes(
      new ValidationPipe({ whitelist: true, forbidNonWhitelisted: true, transform: true }),
    );
    app.useGlobalFilters(new DomainExceptionFilter());
    await app.init();
  });

  afterAll(async () => {
    await app.close();
  });

  it('GET /api/v1/health returns liveness and queue depth', async () => {
    const res = await request(app.getHttpServer()).get('/api/v1/health').expect(200);
    expect(res.body.status).toBe('ok');
    expect(res.body.service).toBe('flowqueue-engine');
  });

  it('POST /api/v1/jobs enqueues idempotently and GET /api/v1/jobs/:id retrieves it', async () => {
    const enqueueRes = await request(app.getHttpServer())
      .post('/api/v1/jobs')
      .set('x-correlation-id', 'corr-001')
      .send({
        type: 'scholarship.rank',
        idempotencyKey: 'http-job-1',
        payload: { cohort: '2026-1' },
        priority: 'HIGH',
      })
      .expect(202);

    expect(enqueueRes.body.deduplicated).toBe(false);
    const jobId = enqueueRes.body.job.id;

    const getRes = await request(app.getHttpServer()).get(`/api/v1/jobs/${jobId}`).expect(200);
    expect(getRes.body.id).toBe(jobId);
    expect(getRes.body.priority).toBe('HIGH');

    // Missing job returns 404 from DomainExceptionFilter
    await request(app.getHttpServer()).get('/api/v1/jobs/non-existent-id').expect(404);
  });

  it('POST /api/v1/batches/ingest ingests in bulk and caches summary endpoint', async () => {
    const ingestRes = await request(app.getHttpServer())
      .post('/api/v1/batches/ingest')
      .send({
        source: 'api-test',
        chunkSize: 2,
        items: [
          { type: 'sync', idempotencyKey: 'b-1', payload: { n: 1 } },
          { type: 'sync', idempotencyKey: 'b-2', payload: { n: 2 } },
          { type: 'sync', idempotencyKey: 'b-3', payload: { n: 3 } },
        ],
      })
      .expect(202);

    expect(ingestRes.body.insertedCount).toBe(3);
    expect(ingestRes.body.chunksProcessed).toBe(2);

    const batchId = ingestRes.body.id;
    const summary1 = await request(app.getHttpServer())
      .get(`/api/v1/batches/${batchId}/summary`)
      .expect(200);
    expect(summary1.body.cacheHit).toBe(false);
    expect(summary1.body.total).toBe(3);

    const summary2 = await request(app.getHttpServer())
      .get(`/api/v1/batches/${batchId}/summary`)
      .expect(200);
    expect(summary2.body.cacheHit).toBe(true);
  });
});
