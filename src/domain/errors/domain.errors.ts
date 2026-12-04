export class DomainError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class JobNotFoundError extends DomainError {
  constructor(public readonly jobId: string) {
    super(`Job '${jobId}' was not found.`);
  }
}

export class InvalidJobStateError extends DomainError {
  constructor(message: string) {
    super(message);
  }
}

export class BatchNotFoundError extends DomainError {
  constructor(public readonly batchId: string) {
    super(`Batch '${batchId}' was not found.`);
  }
}
