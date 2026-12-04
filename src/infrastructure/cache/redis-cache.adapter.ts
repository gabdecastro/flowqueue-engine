import Redis from 'ioredis';
import { CachePort } from '../../domain/ports/ports';

/**
 * Redis cache-aside adapter with +/-10% TTL jitter (stampede mitigation)
 * and Redis Set tag-based invalidation executed in atomic pipelines.
 */
export class RedisCacheAdapter implements CachePort {
  private readonly client: Redis;

  constructor(
    redisUrl: string,
    private readonly namespace = 'flowqueue',
  ) {
    this.client = new Redis(redisUrl, { maxRetriesPerRequest: 3 });
  }

  private nsKey(key: string): string {
    return `${this.namespace}:${key}`;
  }

  private tagKey(tag: string): string {
    return `${this.namespace}:tag:${tag}`;
  }

  public async get<T>(key: string): Promise<T | null> {
    const raw = await this.client.get(this.nsKey(key));
    return raw ? (JSON.parse(raw) as T) : null;
  }

  public async set<T>(
    key: string,
    value: T,
    ttlSeconds: number,
    tags: string[] = [],
  ): Promise<void> {
    const jitteredTtl = Math.max(1, Math.round(ttlSeconds * (0.9 + Math.random() * 0.2)));
    const fullKey = this.nsKey(key);
    const pipeline = this.client.pipeline();
    pipeline.set(fullKey, JSON.stringify(value), 'EX', jitteredTtl);

    for (const tag of tags) {
      const tKey = this.tagKey(tag);
      pipeline.sadd(tKey, fullKey);
      pipeline.expire(tKey, jitteredTtl);
    }

    await pipeline.exec();
  }

  public async invalidateTag(tag: string): Promise<number> {
    const tKey = this.tagKey(tag);
    const members = await this.client.smembers(tKey);
    if (members.length === 0) {
      return 0;
    }

    const pipeline = this.client.pipeline();
    pipeline.del(...members);
    pipeline.del(tKey);
    const results = await pipeline.exec();
    return Number(results?.[0]?.[1] ?? 0);
  }

  public async close(): Promise<void> {
    await this.client.quit();
  }
}
