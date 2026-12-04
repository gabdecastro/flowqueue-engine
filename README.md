# FlowQueue Engine — Distributed Job Orchestration, Messaging & Bulk Ingestion Platform

[![CI](https://github.com/gabdecastro/flowqueue-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/gabdecastro/flowqueue-engine/actions/workflows/ci.yml)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.7-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![NestJS](https://img.shields.io/badge/NestJS-11-E0234E?logo=nestjs&logoColor=white)](https://nestjs.com/)
[![Architecture](https://img.shields.io/badge/Architecture-Hexagonal%20%7C%20Event--Driven-6E40C9)](#architecture)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**FlowQueue Engine** is a high-throughput asynchronous processing and event-driven backend built with **TypeScript**, **Node.js**, **NestJS**, **BullMQ**, **RabbitMQ**, **Redis**, **MongoDB (`bulkWrite`)**, **Nginx**, and **Docker**, following **Hexagonal Architecture (Ports & Adapters)** and **SOLID** principles.

Designed for large-scale workloads such as batch dataset ingestion (tens of thousands to millions of records), multi-stage document review pipelines, report generation, and transactional notifications.

---

## Key Capabilities

- **Dual-Broker Messaging Architecture**:
  - **BullMQ + Redis**: Priority job queues (`HIGH`, `NORMAL`, `LOW`), delayed retries, pipelined bulk enqueueing (`addBulk`), and Dead-Letter Queue (DLQ) inspection & replay.
  - **RabbitMQ (AMQP)**: Durable topic exchange (`flowqueue.events`) paired with a Dead-Letter Exchange (`flowqueue.dlx`) for decoupled domain event broadcasting (`job.enqueued`, `job.completed`, `job.retrying`, `job.dead_lettered`, `job.replayed`, `batch.ingested`).
- **Idempotency & Resilience**:
  - Strict `idempotencyKey` deduplication backed by a unique MongoDB index so retries or duplicate client calls never trigger duplicate side effects.
  - **Exponential Backoff with Jitter** (`RetryPolicyService`) prevents thundering herds when downstream services recover.
  - Automatic Dead-Lettering after `maxAttempts` with safe replay back to the queue (`POST /api/v1/dlq/:id/replay`).
- **High-Throughput Data Access & Performance**:
  - **Chunked `bulkWrite` (`ordered: false` + `$setOnInsert`)**: Processes large batch payloads in bounded chunks (default 500) to avoid event-loop starvation and 16MB BSON limits.
  - **Compound Indexing Strategy**: `{ idempotencyKey: 1 } (unique)`, `{ batchId: 1, status: 1 }`, and `{ status: 1, createdAt: -1 }`.
  - **N+1 Query Elimination**: Batch lookup (`POST /api/v1/jobs/lookup`) loads all requested IDs in a single `$in` query — verified by an automated N+1 regression test.
- **Redis Cache-Aside with Stampede Mitigation**:
  - Caches batch status aggregations with `±10%` TTL jitter and atomic Redis Set tag invalidation (`batch:<id>`) whenever any job in that batch changes state.
- **Horizontal Scalability**:
  - Multi-replica NestJS cluster (`api-1`, `api-2`) load-balanced behind **Nginx** (`least_conn` + keepalive).

---

## Architecture

```mermaid
flowchart LR
    Client["Clients / Producers"] --> Nginx["Nginx Load Balancer\n(least_conn)"]
    Nginx --> API1["NestJS API Replica 1"]
    Nginx --> API2["NestJS API Replica 2"]

    subgraph Core["Hexagonal Core"]
        UseCases["Use Cases\nEnqueue | BulkIngest | Process | ReplayDLQ | Summary"]
        Domain["Domain Entities & Policies\nJobEntity | RetryPolicy | BatchChunker"]
        Ports["Ports (DI Symbols)"]
        UseCases --> Domain
        UseCases --> Ports
    end

    API1 --> UseCases
    API2 --> UseCases

    subgraph Infra["Infrastructure Adapters"]
        Mongo["MongoDB\n(bulkWrite + Compound Indexes)"]
        BullMQ["BullMQ + Redis\n(Priority Queues + Delays)"]
        Rabbit["RabbitMQ\n(Topic Exchange + DLX)"]
        Cache["Redis Cache\n(TTL Jitter + Tag Invalidation)"]
    end

    Ports -.-> Mongo
    Ports -.-> BullMQ
    Ports -.-> Rabbit
    Ports -.-> Cache
```

### Project Structure

```text
src/
├── domain/
│   ├── entities/        # JobEntity (state machine), BatchRun, BatchSummary
│   ├── events/          # DomainEvent builders & routing keys
│   ├── errors/          # JobNotFoundError, InvalidJobStateError, BatchNotFoundError
│   ├── ports/           # JobRepositoryPort, JobQueuePort, EventBusPort, CachePort
│   └── services/        # RetryPolicyService (backoff + jitter), BatchChunkerService
├── application/
│   └── use-cases/       # EnqueueJob, ProcessJob, ReplayDlq, BulkIngestJobs, GetBatchSummary
├── infrastructure/
│   ├── persistence/     # MongoJobRepository (bulkWrite) + InMemoryJobRepository (query telemetry)
│   ├── messaging/       # BullMqQueueAdapter, RabbitMqEventBusAdapter, InMemoryBrokers
│   └── cache/           # RedisCacheAdapter (TTL jitter + tag sets) + InMemoryCacheAdapter
└── presentation/
    ├── controllers/     # REST API endpoints + Swagger annotations
    ├── dto/             # class-validator DTOs
    └── filters/         # DomainExceptionFilter (404/409/400 mapping)
```

---

## Quick Start

### Local Development & Tests (Zero External Services Required)

```bash
# 1. Install dependencies
npm install

# 2. Typecheck, build, and run Jest unit + integration + N+1 regression tests
npm run typecheck
npm run build
npm test

# 3. Start NestJS API locally (in-memory adapters)
npm run start:dev
```

Swagger UI is available at `http://localhost:3000/docs`.

### Full Load-Balanced Production Stack with Docker Compose

Starts **Nginx (load balancer on `:8080`)**, **2 NestJS API replicas**, **MongoDB 7**, **Redis 7**, and **RabbitMQ 3 (Management UI on `:15672`)**:

```bash
docker compose up --build -d
```

---

## Example API Usage

```bash
# Enqueue a priority job with idempotency key
curl -X POST http://localhost:3000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "x-correlation-id: req-001" \
  -d '{
    "type": "scholarship.evaluate-income",
    "idempotencyKey": "applicant-30001-v1",
    "priority": "HIGH",
    "payload": { "applicantId": "30001", "documents": 4 }
  }'

# High-throughput chunked bulk ingestion
curl -X POST http://localhost:3000/api/v1/batches/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "source": "receita-federal-import",
    "chunkSize": 500,
    "items": [
      { "type": "tax.import", "idempotencyKey": "cnpj-1", "payload": { "cnpj": "00000001000101" } },
      { "type": "tax.import", "idempotencyKey": "cnpj-2", "payload": { "cnpj": "00000002000102" } }
    ]
  }'
```

---

## Author

**Gabriel Silva de Castro** — Backend & Distributed Systems Engineer  
[GitHub](https://github.com/gabdecastro) · [LinkedIn](https://linkedin.com/in/gabrielcastroo) · `gabrielcastrog2@gmail.com`
