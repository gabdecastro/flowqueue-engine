import { CachePort } from '../../domain/ports/ports';

interface CacheEntry {
  expiresAt: number;
  value: string;
}

export class InMemoryCacheAdapter implements CachePort {
  private readonly store = new Map<string, CacheEntry>();
  private readonly tagIndex = new Map<string, Set<string>>();

  public async get<T>(key: string): Promise<T | null> {
    const entry = this.store.get(key);
    if (!entry) {
      return null;
    }
    if (Date.now() >= entry.expiresAt) {
      this.store.delete(key);
      return null;
    }
    return JSON.parse(entry.value) as T;
  }

  public async set<T>(
    key: string,
    value: T,
    ttlSeconds: number,
    tags: string[] = [],
  ): Promise<void> {
    const jitteredMs = Math.max(1000, Math.round(ttlSeconds * 1000 * (0.9 + Math.random() * 0.2)));
    this.store.set(key, {
      expiresAt: Date.now() + jitteredMs,
      value: JSON.stringify(value),
    });

    for (const tag of tags) {
      let keys = this.tagIndex.get(tag);
      if (!keys) {
        keys = new Set<string>();
        this.tagIndex.set(tag, keys);
      }
      keys.add(key);
    }
  }

  public async invalidateTag(tag: string): Promise<number> {
    const keys = this.tagIndex.get(tag);
    if (!keys) {
      return 0;
    }
    let deleted = 0;
    for (const key of keys) {
      if (this.store.delete(key)) {
        deleted += 1;
      }
    }
    this.tagIndex.delete(tag);
    return deleted;
  }
}
