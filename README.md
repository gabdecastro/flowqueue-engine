# FlowQueue Engine — Orquestração Distribuída de Jobs, Mensageria & Ingestão em Lote

[![CI](https://github.com/gabdecastro/flowqueue-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/gabdecastro/flowqueue-engine/actions/workflows/ci.yml)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.7-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![NestJS](https://img.shields.io/badge/NestJS-11-E0234E?logo=nestjs&logoColor=white)](https://nestjs.com/)
[![Arquitetura](https://img.shields.io/badge/Arquitetura-Hexagonal%20%7C%20Event--Driven-6E40C9)](#arquitetura)
[![Licença: MIT](https://img.shields.io/badge/Licen%C3%A7a-MIT-blue.svg)](LICENSE)

**FlowQueue Engine** é uma plataforma backend assíncrona e orientada a eventos de alto throughput construída com **TypeScript**, **Node.js**, **NestJS**, **BullMQ**, **RabbitMQ**, **Redis**, **MongoDB (`bulkWrite`)**, **Nginx** e **Docker**, aplicando **Arquitetura Hexagonal (Ports & Adapters)** e princípios **SOLID**.

Projetada para cenários de carga elevada, como importação massiva de bases públicas e privadas (dezenas de milhares a milhões de registros), esteiras automatizadas de análise documental, geração consolidada de relatórios e envio transacional de notificações.

---

## Principais Funcionalidades

- **Arquitetura Dual-Broker de Mensageria**:
  - **BullMQ + Redis**: filas com prioridade (`HIGH`, `NORMAL`, `LOW`), agendamentos com atraso (delay), enfileiramento em lote via pipeline (`addBulk`), workers dedicados com concorrência configurável e inspeção/reprocessamento de **Dead-Letter Queue (DLQ)**.
  - **RabbitMQ (AMQP)**: topic exchange durável (`flowqueue.events`) pareada com **Dead-Letter Exchange (`flowqueue.dlx`)** para difusão desacoplada de eventos de domínio (`job.enqueued`, `job.completed`, `job.retrying`, `job.dead_lettered`, `job.replayed`, `batch.ingested`).
- **Idempotência & Resiliência**:
  - Deduplicação estrita por `idempotencyKey` garantida por índice único no MongoDB — retentativas de clientes nunca geram efeitos colaterais duplicados.
  - **Exponential Backoff com Jitter** (`RetryPolicyService`) para evitar *thundering herd* na recuperação de serviços externos.
  - Roteamento automático para DLQ após `maxAttempts` e endpoint dedicado para replay seguro (`POST /api/v1/dlq/:id/replay`).
- **Alta Performance & Otimização de Acesso a Dados**:
  - **`bulkWrite` Fatiado (`ordered: false` + `$setOnInsert`)**: processa lotes grandes em chunks limitados (padrão: 500 itens) evitando bloqueio do event loop e limites de 16MB BSON.
  - **Índices Compostos**: `{ idempotencyKey: 1 } (unique)`, `{ batchId: 1, status: 1 }` e `{ status: 1, createdAt: -1 }`.
  - **Eliminação de Queries N+1**: busca em lote (`POST /api/v1/jobs/lookup`) carrega múltiplos IDs em uma única consulta `$in` — protegida por teste automatizado de regressão.
- **Cache-Aside no Redis com Mitigação de Stampede**:
  - Armazena agregações de progresso de lotes com jitter de `±10%` no TTL e invalidação atômica por tags via Redis Sets (`batch:<id>`) a cada mudança de estado.
- **Escalabilidade Horizontal**:
  - Réplicas HTTP stateless (`api-1`, `api-2`) balanceadas via **Nginx (`least_conn`)** separadas do container de processamento em background (`worker`).

---

## Arquitetura

```mermaid
flowchart LR
    Client["Clientes / Produtores"] --> Nginx["Nginx Load Balancer\n(least_conn)"]
    Nginx --> API1["NestJS API Réplica 1"]
    Nginx --> API2["NestJS API Réplica 2"]

    subgraph Core["Núcleo Hexagonal"]
        UseCases["Casos de Uso\nEnqueue | BulkIngest | Process | ReplayDLQ | Summary"]
        Domain["Entidades & Políticas\nJobEntity | RetryPolicy | BatchChunker"]
        Ports["Ports ( Contratos DI )"]
        UseCases --> Domain
        UseCases --> Ports
    end

    API1 --> UseCases
    API2 --> UseCases

    subgraph Infra["Adaptadores de Infraestrutura & Workers"]
        Mongo["MongoDB\n(bulkWrite + Índices Compostos)"]
        BullMQ["BullMQ + Redis\n(Filas Prioritárias + Worker)"]
        Rabbit["RabbitMQ\n(Topic Exchange + DLX)"]
        Cache["Redis Cache\n(TTL Jitter + Invalidação por Tag)"]
    end

    Ports -.-> Mongo
    Ports -.-> BullMQ
    Ports -.-> Rabbit
    Ports -.-> Cache
```

### Estrutura de Diretórios

```text
src/
├── domain/
│   ├── entities/        # JobEntity (máquina de estados), BatchRun e BatchSummary
│   ├── events/          # Eventos de domínio e routing keys
│   ├── errors/          # JobNotFoundError, InvalidJobStateError, BatchNotFoundError
│   ├── ports/           # Contratos de Repositório, Fila, EventBus e Cache
│   └── services/        # RetryPolicyService (backoff + jitter) e BatchChunkerService
├── application/
│   └── use-cases/       # EnqueueJob, ProcessJob, ReplayDlq, BulkIngestJobs, GetBatchSummary
├── infrastructure/
│   ├── persistence/     # MongoJobRepository (bulkWrite) e InMemoryJobRepository (telemetria SQL/NoSQL)
│   ├── messaging/       # BullMqQueueAdapter, BullMqWorkerService, RabbitMqEventBusAdapter
│   └── cache/           # RedisCacheAdapter (TTL jitter + Sets) e InMemoryCacheAdapter
└── presentation/
    ├── controllers/     # Endpoints REST + documentação OpenAPI/Swagger
    ├── dto/             # Validação de entrada com class-validator
    └── filters/         # DomainExceptionFilter (mapeamento HTTP 404/409/400)
```

---

## Como Executar

### Ambiente Local & Testes (Sem dependências externas)

```bash
# 1. Instalar dependências
npm install

# 2. Validar tipagem, buildar e rodar suíte Jest (unitários, integração e regressão N+1)
npm run typecheck
npm run build
npm test

# 3. Subir a API localmente (adaptadores em memória)
npm run start:dev
```

O Swagger UI ficará disponível em `http://localhost:3000/docs`.

### Stack Distribuída Completa com Docker Compose

Sobe **Nginx (`:8080`)**, **2 réplicas NestJS API**, **1 Worker BullMQ dedicado**, **MongoDB 7**, **Redis 7** e **RabbitMQ 3 Management (`:15672`)**:

```bash
docker compose up --build -d
```

---

## Exemplos de Uso da API

```bash
# Enfileirar job prioritário com chave de idempotência
curl -X POST http://localhost:3000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "x-correlation-id: req-001" \
  -d '{
    "type": "scholarship.evaluate-income",
    "idempotencyKey": "candidato-30001-v1",
    "priority": "HIGH",
    "payload": { "applicantId": "30001", "documents": 4 }
  }'

# Ingestão em lote fatiada de alta performance
curl -X POST http://localhost:3000/api/v1/batches/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "source": "importacao-receita-federal",
    "chunkSize": 500,
    "items": [
      { "type": "tax.import", "idempotencyKey": "cnpj-1", "payload": { "cnpj": "00000001000101" } },
      { "type": "tax.import", "idempotencyKey": "cnpj-2", "payload": { "cnpj": "00000002000102" } }
    ]
  }'
```

---

## Autor

**Gabriel Silva de Castro** — Desenvolvedor Backend & Sistemas Distribuídos  
[GitHub](https://github.com/gabdecastro) · [LinkedIn](https://www.linkedin.com/in/gabrielcastroo/) · `gabrielcastrog2@gmail.com`
