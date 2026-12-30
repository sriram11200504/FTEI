import { describe, expect, it, beforeEach } from 'vitest';
import { buildApp } from '../src/api/app.js';
import { loadConfig } from '../src/config.js';
import { InMemoryStorageAdapter } from '../src/db/in-memory.js';
import { ServiceMetrics } from '../src/metrics.js';
import { InMemoryRedisCoordClient } from '../src/redis/client.js';
import { EventWorker, computeBackoffMs } from '../src/worker/processor.js';

function createTestContext(configOverrides: Record<string, unknown> = {}) {
  const config = loadConfig({
    NODE_ENV: 'test',
    LOG_LEVEL: 'silent',
    RATE_LIMIT_CAPACITY: 5,
    RATE_LIMIT_REFILL_PER_SEC: 1,
    WORKER_MAX_ATTEMPTS: 3,
    WORKER_BACKOFF_BASE_MS: 10,
    WORKER_BACKOFF_MAX_MS: 100,
    ...configOverrides,
  });
  const storage = new InMemoryStorageAdapter();
  const redis = new InMemoryRedisCoordClient();
  const metrics = new ServiceMetrics(false);
  const app = buildApp({ config, storage, redis, metrics });
  return { config, storage, redis, metrics, app };
}

describe('FTEI Service', () => {
  let ctx: ReturnType<typeof createTestContext>;

  beforeEach(async () => {
    ctx = createTestContext();
    await ctx.storage.upsertTenant({
      id: 'tenant-1',
      name: 'Tenant One',
      apiKey: 'key-1',
      rateLimitCapacity: 5,
      rateLimitRefillPerSec: 1,
    });
    await ctx.storage.upsertTenant({
      id: 'tenant-inactive',
      name: 'Inactive Tenant',
      apiKey: 'key-inactive',
      isActive: false,
    });
  });

  describe('Ingestion Pipeline', () => {
    it('enforces tenant API key authentication and active status', async () => {
      const noAuth = await ctx.app.inject({ method: 'POST', url: '/v1/events', payload: {} });
      expect(noAuth.statusCode).toBe(401);

      const badAuth = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'wrong' },
        payload: {
          event_id: 'evt-1',
          event_type: 'test.event',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: {},
        },
      });
      expect(badAuth.statusCode).toBe(401);

      const inactive = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-inactive' },
        payload: {
          event_id: 'evt-1',
          event_type: 'test.event',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: {},
        },
      });
      expect(inactive.statusCode).toBe(403);
    });

    it('enforces strict schema validation (rejects missing or unknown fields)', async () => {
      const unknownField = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-1',
          event_type: 'test.event',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: { a: 1 },
          unexpected_field: 'nope',
        },
      });
      expect(unknownField.statusCode).toBe(400);
    });

    it('queues valid events with 202 Accepted and X-Request-Id tracing', async () => {
      const res = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: {
          'x-api-key': 'key-1',
          'x-request-id': 'trace-abc-123',
        },
        payload: {
          event_id: 'evt-100',
          event_type: 'order.paid',
          occurred_at: '2026-12-29T10:00:00Z',
          entity_id: 'order-99',
          payload: { total: 500 },
        },
      });

      expect(res.statusCode).toBe(202);
      expect(res.headers['x-request-id']).toBe('trace-abc-123');
      const body = res.json();
      expect(body.status).toBe('accepted');
      expect(body.deduplicated).toBe(false);
      expect(body.request_id).toBe('trace-abc-123');
    });

    it('enforces per-tenant token-bucket rate limiting with 429 and Retry-After', async () => {
      for (let i = 0; i < 5; i++) {
        const res = await ctx.app.inject({
          method: 'POST',
          url: '/v1/events',
          headers: { 'x-api-key': 'key-1' },
          payload: {
            event_id: `evt-rl-${i}`,
            event_type: 'ping',
            occurred_at: '2026-12-29T10:00:00Z',
            payload: {},
          },
        });
        expect(res.statusCode).toBe(202);
      }

      const throttled = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-rl-overflow',
          event_type: 'ping',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: {},
        },
      });
      expect(throttled.statusCode).toBe(429);
      expect(throttled.headers['retry-after']).toBeDefined();
    });
  });

  describe('Exactly-Once-Effect Semantics', () => {
    it('deduplicates retries at Redis lease layer and Postgres unique layer', async () => {
      const payload = {
        event_id: 'evt-dup-1',
        event_type: 'invoice.created',
        occurred_at: '2026-12-29T10:00:00Z',
        entity_id: 'inv-1',
        payload: { amount: 100 },
      };

      const first = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload,
      });
      expect(first.statusCode).toBe(202);
      expect(first.json().deduplicated).toBe(false);

      const second = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload,
      });
      expect(second.statusCode).toBe(202);
      expect(second.json().deduplicated).toBe(true);
      expect(second.json().dedup_layer).toBe('redis_lease');

      // Even if Redis is unavailable (lease bypassed), Postgres unique constraint deduplicates
      ctx.redis.setAvailable(false);
      const third = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload,
      });
      expect(third.statusCode).toBe(202);
      expect(third.json().deduplicated).toBe(true);
      expect(third.json().dedup_layer).toBe('postgres_unique');
    });

    it('performs idempotent consumer completion even if called twice', async () => {
      await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-idem-1',
          event_type: 'account.credited',
          occurred_at: '2026-12-29T10:00:00Z',
          entity_id: 'acct-42',
          payload: { delta: 10 },
        },
      });

      const batch = await ctx.storage.claimBatch('w-1', 10, 30);
      expect(batch).toHaveLength(1);

      const firstComplete = await ctx.storage.completeEventIdempotently(batch[0]);
      const secondComplete = await ctx.storage.completeEventIdempotently(batch[0]);
      expect(firstComplete.inserted).toBe(true);
      expect(secondComplete.inserted).toBe(false);

      const agg = ctx.storage.getEntityAggregate('tenant-1', 'acct-42');
      expect(agg?.eventCount).toBe(1);
    });
  });

  describe('DLQ, Backoff, Redaction & Safe Replay', () => {
    it('computes bounded exponential backoff with jitter', () => {
      const low = computeBackoffMs(1, 100, 1000, () => 0);
      const high = computeBackoffMs(1, 100, 1000, () => 0.999);
      expect(low).toBeGreaterThanOrEqual(50);
      expect(high).toBeLessThanOrEqual(100);

      const capped = computeBackoffMs(10, 100, 1000, () => 1);
      expect(capped).toBeLessThanOrEqual(1000);
    });

    it('routes repeated failures to DLQ, redacts PII, patches payload, and replays safely', async () => {
      await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-fail-1',
          event_type: 'user.signup',
          occurred_at: '2026-12-29T10:00:00Z',
          entity_id: 'user-7',
          payload: { email: 'alice@example.com', force_fail: true },
        },
      });

      const worker = new EventWorker({
        config: ctx.config,
        storage: ctx.storage,
        metrics: ctx.metrics,
      });

      // Run 3 attempts (maxAttempts = 3)
      for (let i = 0; i < 3; i++) {
        await worker.processBatchOnce();
        await new Promise((r) => setTimeout(r, 25));
      }

      const listRes = await ctx.app.inject({
        method: 'GET',
        url: '/v1/admin/dlq?status=pending',
        headers: { 'x-admin-key': ctx.config.ADMIN_API_KEY },
      });
      expect(listRes.statusCode).toBe(200);
      const listBody = listRes.json();
      expect(listBody.count).toBe(1);
      const dlqId = listBody.items[0].id as string;

      // Redact email and patch force_fail -> false
      const patchRes = await ctx.app.inject({
        method: 'PATCH',
        url: `/v1/admin/dlq/${dlqId}`,
        headers: { 'x-admin-key': ctx.config.ADMIN_API_KEY },
        payload: {
          redact_fields: ['email'],
          patch_payload: { force_fail: false },
          patched_by: 'oncall-sre',
          patch_notes: 'Redacted PII and cleared force_fail',
        },
      });
      expect(patchRes.statusCode).toBe(200);
      expect(patchRes.json().payload.email).toBe('[REDACTED]');
      expect(patchRes.json().payload.force_fail).toBe(false);
      expect(patchRes.json().redactedAt).not.toBeNull();

      // Replay batch
      const replayRes = await ctx.app.inject({
        method: 'POST',
        url: '/v1/admin/dlq/replay',
        headers: { 'x-admin-key': ctx.config.ADMIN_API_KEY },
        payload: { ids: [dlqId] },
      });
      expect(replayRes.statusCode).toBe(200);
      expect(replayRes.json().replayed).toBe(1);

      // Replaying same ID again is a safe no-op (skipped)
      const secondReplay = await ctx.app.inject({
        method: 'POST',
        url: '/v1/admin/dlq/replay',
        headers: { 'x-admin-key': ctx.config.ADMIN_API_KEY },
        payload: { ids: [dlqId] },
      });
      expect(secondReplay.statusCode).toBe(200);
      expect(secondReplay.json().replayed).toBe(0);
      expect(secondReplay.json().skipped).toBe(1);

      // Worker now processes the replayed event cleanly
      const processedCount = await worker.processBatchOnce();
      expect(processedCount).toBe(1);
      const processed = await ctx.storage.getProcessedEvent('tenant-1', 'evt-fail-1');
      expect(processed?.payload.email).toBe('[REDACTED]');
    });
  });

  describe('Degraded-Mode Behavior & Prometheus Metrics', () => {
    it('supports fail-open on ingestion and fail-closed on admin replay when Redis is down', async () => {
      ctx.redis.setAvailable(false);

      const healthOpen = await ctx.app.inject({ method: 'GET', url: '/health' });
      expect(healthOpen.statusCode).toBe(200);
      expect(healthOpen.json().status).toBe('degraded');
      expect(healthOpen.headers['x-degraded-mode']).toBe('redis-unavailable');

      const ingestOpen = await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-degraded-1',
          event_type: 'order.created',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: { ok: true },
        },
      });
      expect(ingestOpen.statusCode).toBe(202);
      expect(ingestOpen.headers['x-degraded-mode']).toBe('redis-unavailable');

      const replayClosed = await ctx.app.inject({
        method: 'POST',
        url: '/v1/admin/dlq/replay',
        headers: { 'x-admin-key': ctx.config.ADMIN_API_KEY },
        payload: { ids: ['00000000-0000-0000-0000-000000000001'] },
      });
      expect(replayClosed.statusCode).toBe(503);
    });

    it('supports fail-closed on ingestion when configured', async () => {
      const closedCtx = createTestContext({ REDIS_POLICY_INGEST: 'fail-closed' });
      await closedCtx.storage.upsertTenant({ id: 'tenant-1', name: 'T1', apiKey: 'key-1' });
      closedCtx.redis.setAvailable(false);

      const res = await closedCtx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-closed-1',
          event_type: 'order.created',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: {},
        },
      });
      expect(res.statusCode).toBe(503);
    });

    it('exposes Prometheus metrics for lag, DLQ depth, and latency', async () => {
      await ctx.app.inject({
        method: 'POST',
        url: '/v1/events',
        headers: { 'x-api-key': 'key-1' },
        payload: {
          event_id: 'evt-metrics-1',
          event_type: 'metric.test',
          occurred_at: '2026-12-29T10:00:00Z',
          payload: {},
        },
      });

      const metricsRes = await ctx.app.inject({ method: 'GET', url: '/metrics' });
      expect(metricsRes.statusCode).toBe(200);
      expect(metricsRes.body).toContain('ftei_queue_lag_events 1');
      expect(metricsRes.body).toContain('ftei_dlq_depth 0');
      expect(metricsRes.body).toContain('ftei_http_request_duration_seconds');
      expect(metricsRes.body).toContain('ftei_events_ingested_total');
    });
  });
});

