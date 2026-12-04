import { randomUUID } from 'node:crypto';

export type RoutingKey =
  | 'job.enqueued'
  | 'job.completed'
  | 'job.retrying'
  | 'job.dead_lettered'
  | 'job.replayed'
  | 'batch.ingested';

export interface DomainEvent<T = Record<string, unknown>> {
  eventId: string;
  routingKey: RoutingKey;
  occurredAt: string;
  correlationId?: string;
  payload: T;
}

export function buildDomainEvent<T>(
  routingKey: RoutingKey,
  payload: T,
  correlationId?: string,
): DomainEvent<T> {
  return {
    eventId: randomUUID(),
    routingKey,
    occurredAt: new Date().toISOString(),
    correlationId,
    payload,
  };
}
