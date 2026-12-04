import { randomUUID } from 'node:crypto';

export type JobStatus =
  | 'QUEUED'
  | 'PROCESSING'
  | 'COMPLETED'
  | 'RETRYING'
  | 'DEAD_LETTERED';

export type JobPriority = 'HIGH' | 'NORMAL' | 'LOW';

export interface JobProps {
  id?: string;
  batchId?: string;
  type: string;
  idempotencyKey: string;
  payload: Record<string, unknown>;
  priority?: JobPriority;
  status?: JobStatus;
  attempts?: number;
  maxAttempts?: number;
  lastError?: string | null;
  nextRunAt?: Date | null;
  createdAt?: Date;
  updatedAt?: Date;
  completedAt?: Date | null;
}

export class JobEntity {
  public readonly id: string;
  public readonly batchId?: string;
  public readonly type: string;
  public readonly idempotencyKey: string;
  public readonly payload: Record<string, unknown>;
  public readonly priority: JobPriority;
  public status: JobStatus;
  public attempts: number;
  public readonly maxAttempts: number;
  public lastError: string | null;
  public nextRunAt: Date | null;
  public readonly createdAt: Date;
  public updatedAt: Date;
  public completedAt: Date | null;

  constructor(props: JobProps) {
    this.id = props.id ?? randomUUID();
    this.batchId = props.batchId;
    this.type = props.type;
    this.idempotencyKey = props.idempotencyKey;
    this.payload = props.payload;
    this.priority = props.priority ?? 'NORMAL';
    this.status = props.status ?? 'QUEUED';
    this.attempts = props.attempts ?? 0;
    this.maxAttempts = props.maxAttempts ?? 4;
    this.lastError = props.lastError ?? null;
    this.nextRunAt = props.nextRunAt ?? null;
    this.createdAt = props.createdAt ?? new Date();
    this.updatedAt = props.updatedAt ?? new Date();
    this.completedAt = props.completedAt ?? null;
  }

  public markProcessing(): void {
    this.status = 'PROCESSING';
    this.attempts += 1;
    this.updatedAt = new Date();
  }

  public markCompleted(): void {
    this.status = 'COMPLETED';
    this.lastError = null;
    this.nextRunAt = null;
    const now = new Date();
    this.completedAt = now;
    this.updatedAt = now;
  }

  public markFailure(errorMessage: string, retryDelayMs: number | null): void {
    this.lastError = errorMessage;
    this.updatedAt = new Date();

    if (retryDelayMs !== null && this.attempts < this.maxAttempts) {
      this.status = 'RETRYING';
      this.nextRunAt = new Date(Date.now() + retryDelayMs);
    } else {
      this.status = 'DEAD_LETTERED';
      this.nextRunAt = null;
    }
  }

  public resetForReplay(): void {
    this.status = 'QUEUED';
    this.attempts = 0;
    this.lastError = null;
    this.nextRunAt = null;
    this.updatedAt = new Date();
  }

  public priorityScore(): number {
    switch (this.priority) {
      case 'HIGH':
        return 1;
      case 'NORMAL':
        return 5;
      case 'LOW':
        return 10;
    }
  }
}
