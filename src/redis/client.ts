import { Redis } from 'ioredis';
import type { DedupLeaseResult, RateLimitResult } from '../types.js';

export class RedisUnavailableError extends Error {
  constructor(message = 'Redis is unavailable') {
    super(message);
    this.name = 'RedisUnavailableError';
  }
}

export interface RedisCoordClient {
  consumeTokenBucket(
    tenantId: string,
    capacity: number,
    refillPerSec: number,
    nowMs?: number,
  ): Promise<Omit<RateLimitResult, 'degraded'>>;
  acquireDedupLease(tenantId: string, eventId: string, ttlSeconds: number): Promise<Omit<DedupLeaseResult, 'degraded'>>;
  acquireLock(lockKey: string, ttlSeconds: number): Promise<boolean>;
  releaseLock(lockKey: string): Promise<void>;
  ping(): Promise<boolean>;
  close(): Promise<void>;
}

const TOKEN_BUCKET_LUA = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local requested = 1

local bucket = redis.call("HMGET", key, "tokens", "last_refill_ms")
local tokens = tonumber(bucket[1])
local last_refill_ms = tonumber(bucket[2])

if tokens == nil then
  tokens = capacity
  last_refill_ms = now_ms
else
  local elapsed_sec = math.max(0, (now_ms - last_refill_ms) / 1000.0)
  tokens = math.min(capacity, tokens + (elapsed_sec * refill_rate))
  last_refill_ms = now_ms
end

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

local ttl_sec = math.ceil((capacity / math.max(refill_rate, 0.001)) * 2)
redis.call("HSET", key, "tokens", tokens, "last_refill_ms", last_refill_ms)
redis.call("EXPIRE", key, math.max(ttl_sec, 60))

local reset_after = 0
if allowed == 0 then
  reset_after = math.ceil((requested - tokens) / math.max(refill_rate, 0.001))
end

return { allowed, math.floor(tokens), capacity, reset_after }
`;

export class IoRedisCoordClient implements RedisCoordClient {
  private readonly redis: Redis;

  constructor(redisUrl: string) {
    this.redis = new Redis(redisUrl, {
      maxRetriesPerRequest: 1,
      enableReadyCheck: true,
      connectTimeout: 2000,
      commandTimeout: 1500,
      retryStrategy: (times) => Math.min(times * 200, 2000),
    });
    this.redis.on('error', () => {
      // Errors are surfaced per-command so degraded-mode policies can handle them
    });
  }

  async consumeTokenBucket(
    tenantId: string,
    capacity: number,
    refillPerSec: number,
    nowMs = Date.now(),
  ): Promise<Omit<RateLimitResult, 'degraded'>> {
    try {
      const key = `rl:tb:${tenantId}`;
      const res = (await this.redis.eval(TOKEN_BUCKET_LUA, 1, key, capacity, refillPerSec, nowMs)) as [
        number,
        number,
        number,
        number,
      ];
      return {
        allowed: Number(res[0]) === 1,
        remaining: Number(res[1]),
        limit: Number(res[2]),
        resetAfterSeconds: Number(res[3]),
      };
    } catch (err) {
      throw new RedisUnavailableError((err as Error).message);
    }
  }

  async acquireDedupLease(
    tenantId: string,
    eventId: string,
    ttlSeconds: number,
  ): Promise<Omit<DedupLeaseResult, 'degraded'>> {
    try {
      const key = `dedup:${tenantId}:${eventId}`;
      const res = await this.redis.set(key, '1', 'EX', ttlSeconds, 'NX');
      return { acquired: res === 'OK' };
    } catch (err) {
      throw new RedisUnavailableError((err as Error).message);
    }
  }

  async acquireLock(lockKey: string, ttlSeconds: number): Promise<boolean> {
    try {
      const res = await this.redis.set(`lock:${lockKey}`, '1', 'EX', ttlSeconds, 'NX');
      return res === 'OK';
    } catch (err) {
      throw new RedisUnavailableError((err as Error).message);
    }
  }

  async releaseLock(lockKey: string): Promise<void> {
    try {
      await this.redis.del(`lock:${lockKey}`);
    } catch {
      // Best effort on release
    }
  }

  async ping(): Promise<boolean> {
    try {
      const pong = await this.redis.ping();
      return pong === 'PONG';
    } catch {
      return false;
    }
  }

  async close(): Promise<void> {
    await this.redis.quit().catch(() => {
      this.redis.disconnect();
    });
  }
}

export class InMemoryRedisCoordClient implements RedisCoordClient {
  private available = true;
  private readonly buckets = new Map<string, { tokens: number; lastRefillMs: number }>();
  private readonly dedupLeases = new Map<string, number>();
  private readonly locks = new Map<string, number>();

  setAvailable(available: boolean): void {
    this.available = available;
  }

  private assertAvailable(): void {
    if (!this.available) {
      throw new RedisUnavailableError('Simulated Redis outage');
    }
  }

  async consumeTokenBucket(
    tenantId: string,
    capacity: number,
    refillPerSec: number,
    nowMs = Date.now(),
  ): Promise<Omit<RateLimitResult, 'degraded'>> {
    this.assertAvailable();
    const existing = this.buckets.get(tenantId);
    let tokens: number;
    if (!existing) {
      tokens = capacity;
    } else {
      const elapsedSec = Math.max(0, (nowMs - existing.lastRefillMs) / 1000);
      tokens = Math.min(capacity, existing.tokens + elapsedSec * refillPerSec);
    }

    let allowed = false;
    if (tokens >= 1) {
      tokens -= 1;
      allowed = true;
    }

    this.buckets.set(tenantId, { tokens, lastRefillMs: nowMs });
    const resetAfterSeconds = allowed ? 0 : Math.ceil((1 - tokens) / Math.max(refillPerSec, 0.001));

    return {
      allowed,
      remaining: Math.floor(tokens),
      limit: capacity,
      resetAfterSeconds,
    };
  }

  async acquireDedupLease(
    tenantId: string,
    eventId: string,
    ttlSeconds: number,
  ): Promise<Omit<DedupLeaseResult, 'degraded'>> {
    this.assertAvailable();
    const key = `${tenantId}:${eventId}`;
    const now = Date.now();
    const expiresAt = this.dedupLeases.get(key);
    if (expiresAt !== undefined && expiresAt > now) {
      return { acquired: false };
    }
    this.dedupLeases.set(key, now + ttlSeconds * 1000);
    return { acquired: true };
  }

  async acquireLock(lockKey: string, ttlSeconds: number): Promise<boolean> {
    this.assertAvailable();
    const now = Date.now();
    const expiresAt = this.locks.get(lockKey);
    if (expiresAt !== undefined && expiresAt > now) {
      return false;
    }
    this.locks.set(lockKey, now + ttlSeconds * 1000);
    return true;
  }

  async releaseLock(lockKey: string): Promise<void> {
    if (!this.available) return;
    this.locks.delete(lockKey);
  }

  async ping(): Promise<boolean> {
    return this.available;
  }

  async close(): Promise<void> {
    // No-op
  }
}

