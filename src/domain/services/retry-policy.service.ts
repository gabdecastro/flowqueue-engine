export interface RetryPolicyConfig {
  baseDelayMs: number;
  maxDelayMs: number;
  jitterRatio: number;
}

/**
 * Exponential backoff with configurable jitter to prevent thundering herds
 * when downstream integrations recover from transient failures.
 */
export class RetryPolicyService {
  private readonly config: RetryPolicyConfig;

  constructor(config?: Partial<RetryPolicyConfig>) {
    this.config = {
      baseDelayMs: config?.baseDelayMs ?? 1_000,
      maxDelayMs: config?.maxDelayMs ?? 60_000,
      jitterRatio: config?.jitterRatio ?? 0.25,
    };
  }

  public computeDelayMs(attempt: number, maxAttempts: number, randomFn = Math.random): number | null {
    if (attempt >= maxAttempts) {
      return null;
    }

    const exponential = this.config.baseDelayMs * Math.pow(2, Math.max(0, attempt - 1));
    const capped = Math.min(exponential, this.config.maxDelayMs);
    const jitterWindow = capped * this.config.jitterRatio;
    const offset = (randomFn() * 2 - 1) * jitterWindow;

    return Math.max(100, Math.round(capped + offset));
  }
}
