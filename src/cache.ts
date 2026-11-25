export interface CacheStats {
  size: number;
  hits: number;
  misses: number;
}

interface CacheEntry<V> {
  value: V;
  expiresAt: number;
}

export class TtlCache<K, V> {
  private readonly maxEntries: number;
  private readonly now: () => number;
  private readonly map = new Map<K, CacheEntry<V>>();
  private hits = 0;
  private misses = 0;

  constructor(maxEntries = 2000, now: () => number = () => Date.now()) {
    this.maxEntries = maxEntries;
    this.now = now;
  }

  get(key: K): V | undefined {
    const entry = this.map.get(key);
    if (!entry) {
      this.misses += 1;
      return undefined;
    }
    if (entry.expiresAt <= this.now()) {
      this.map.delete(key);
      this.misses += 1;
      return undefined;
    }
    // Refresh insertion order for LRU eviction.
    this.map.delete(key);
    this.map.set(key, entry);
    this.hits += 1;
    return entry.value;
  }

  set(key: K, value: V, ttlMs: number): void {
    if (ttlMs <= 0) return;
    if (this.map.has(key)) {
      this.map.delete(key);
    } else if (this.map.size >= this.maxEntries) {
      const oldest = this.map.keys().next().value;
      if (oldest !== undefined) this.map.delete(oldest);
    }
    this.map.set(key, { value, expiresAt: this.now() + ttlMs });
  }

  delete(key: K): boolean {
    return this.map.delete(key);
  }

  clear(): void {
    this.map.clear();
  }

  stats(): CacheStats {
    const t = this.now();
    for (const [key, entry] of this.map) {
      if (entry.expiresAt <= t) this.map.delete(key);
    }
    return {
      size: this.map.size,
      hits: this.hits,
      misses: this.misses,
    };
  }
}
