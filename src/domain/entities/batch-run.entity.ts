import { randomUUID } from 'node:crypto';

export interface BatchSummary {
  batchId: string;
  total: number;
  queued: number;
  processing: number;
  retrying: number;
  completed: number;
  deadLettered: number;
  completionRate: number;
  cacheHit: boolean;
}

export interface BatchRun {
  id: string;
  source: string;
  totalRequested: number;
  insertedCount: number;
  deduplicatedCount: number;
  chunksProcessed: number;
  createdAt: Date;
}

export function createBatchRun(params: {
  id?: string;
  source: string;
  totalRequested: number;
  insertedCount: number;
  deduplicatedCount: number;
  chunksProcessed: number;
}): BatchRun {
  return {
    id: params.id ?? randomUUID(),
    source: params.source,
    totalRequested: params.totalRequested,
    insertedCount: params.insertedCount,
    deduplicatedCount: params.deduplicatedCount,
    chunksProcessed: params.chunksProcessed,
    createdAt: new Date(),
  };
}
