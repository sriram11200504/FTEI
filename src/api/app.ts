import crypto from 'node:crypto';
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import type { AppConfig } from '../config.js';
import type { StorageAdapter } from '../db/storage.js';
import { ServiceMetrics } from '../metrics.js';
import { type RedisCoordClient, RedisUnavailableError } from '../redis/client.js';
import type { DlqStatus, IngestEventPayload, Tenant } from '../types.js';

export interface AppDependencies {
  config: AppConfig;
  storage: StorageAdapter;
  redis: RedisCoordClient;
  metrics?: ServiceMetrics;
}

declare module 'fastify' {
  interface FastifyRequest {
    tenant?: Tenant;
    traceId: string;
    startHrTime: bigint;
  }
}

const ISO_DATE_REGEX = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/;

const ingestBodySchema = {
  type: 'object',
  additionalProperties: false,
  required: ['event_id', 'event_type', 'occurred_at', 'payload'],
  properties: {
    event_id: { type: 'string', minLength: 1, maxLength: 128, pattern: '^[a-zA-Z0-9._:-]+$' },
    event_type: { type: 'string', minLength: 1, maxLength: 128 },
    occurred_at: { type: 'string', pattern: ISO_DATE_REGEX.source },
    entity_id: { type: 'string', minLength: 1, maxLength: 128 },
    payload: { type: 'object' },
    metadata: {
      type: 'object',
      additionalProperties: { type: 'string', maxLength: 512 },
    },
  },
} as const;

const dlqPatchBodySchema = {
  type: 'object',
  additionalProperties: false,
  required: ['patched_by'],
  properties: {
    redact_fields: {
      type: 'array',
      items: { type: 'string', minLength: 1, maxLength: 128 },
    },
    patch_payload: { type: 'object' },
    patched_by: { type: 'string', minLength: 1, maxLength: 128 },
    patch_notes: { type: 'string', maxLength: 500 },
  },
} as const;

const dlqReplayBodySchema = {
  type: 'object',
  additionalProperties: false,
  required: ['ids'],
  properties: {
    ids: {
      type: 'array',
      minItems: 1,
      maxItems: 200,
      items: { type: 'string', minLength: 1 },
    },
    max_batch_size: { type: 'integer', minimum: 1, maximum: 200 },
  },
} as const;

function extractApiKey(request: FastifyRequest): string | null {
  const xApiKey = request.headers['x-api-key'];
  if (typeof xApiKey === 'string' && xApiKey.trim().length > 0) {
    return xApiKey.trim();
  }
  const auth = request.headers.authorization;
  if (typeof auth === 'string' && auth.toLowerCase().startsWith('bearer ')) {
    const token = auth.slice(7).trim();
    return token.length > 0 ? token : null;
  }
  return null;
}

export function buildApp(deps: AppDependencies): FastifyInstance {
  const { config, storage, redis } = deps;
  const metrics = deps.metrics ?? new ServiceMetrics(config.NODE_ENV !== 'test');

  const app = Fastify({
    logger: config.LOG_LEVEL === 'silent' ? false : { level: config.LOG_LEVEL },
    ajv: {
      customOptions: {
        removeAdditional: false,
        allErrors: true,
      },
    },
  });

  // Tracing + timing hooks
  app.addHook('onRequest', async (request, reply) => {
    const incomingId = request.headers['x-request-id'];
    const traceId =
      typeof incomingId === 'string' && incomingId.trim().length > 0 && incomingId.length <= 128
        ? incomingId.trim()
        : crypto.randomUUID();
    request.traceId = traceId;
    request.startHrTime = process.hrtime.bigint();
    reply.header('X-Request-Id', traceId);
  });

  app.addHook('onResponse', async (request, reply) => {
    const elapsedNs = Number(process.hrtime.bigint() - request.startHrTime);
    const route = request.routeOptions?.url ?? request.url;
    metrics.httpRequestDurationSeconds.observe(
      {
        method: request.method,
        route,
        status_code: String(reply.statusCode),
      },
      elapsedNs / 1e9,
    );
  });

  // Health check with configurable Redis degraded-mode policy
  app.get('/health', async (_request, reply) => {
    const [pgOk, redisOk] = await Promise.all([storage.ping(), redis.ping()]);
    if (!pgOk) {
      return reply.code(503).send({
        status: 'unhealthy',
        postgres: 'unavailable',
        redis: redisOk ? 'ok' : 'unavailable',
      });
    }

    if (!redisOk) {
      if (config.REDIS_POLICY_HEALTH === 'fail-closed') {
        metrics.redisDegradedTotal.inc({ route: '/health', policy: 'fail-closed', action: 'reject_503' });
        return reply.code(503).send({
          status: 'unhealthy',
          postgres: 'ok',
          redis: 'unavailable',
          degraded_policy: 'fail-closed',
        });
      }
      metrics.redisDegradedTotal.inc({ route: '/health', policy: 'fail-open', action: 'degraded_200' });
      reply.header('X-Degraded-Mode', 'redis-unavailable');
      return reply.code(200).send({
        status: 'degraded',
        postgres: 'ok',
        redis: 'unavailable',
        degraded_policy: 'fail-open',
      });
    }

    return reply.code(200).send({
      status: 'ok',
      postgres: 'ok',
      redis: 'ok',
    });
  });

  // Prometheus metrics endpoint
  app.get('/metrics', async (_request, reply) => {
    const stats = await storage.getQueueStats();
    metrics.queueLagEvents.set(stats.lagEvents);
    metrics.queueLagSeconds.set(stats.lagSeconds);
    metrics.dlqDepth.set(stats.dlqDepth);

    reply.header('Content-Type', metrics.registry.contentType);
    return reply.send(await metrics.registry.metrics());
  });

  // Tenant auth preHandler (authenticates before body schema validation)
  async function requireTenant(request: FastifyRequest, reply: FastifyReply): Promise<void> {
    const rawKey = extractApiKey(request);
    if (!rawKey) {
      await reply.code(401).send({
        error: 'Unauthorized',
        message: 'Missing API key in X-Api-Key or Authorization Bearer header',
        request_id: request.traceId,
      });
      return;
    }

    const tenant = await storage.findTenantByApiKey(rawKey);
    if (!tenant) {
      await reply.code(401).send({
        error: 'Unauthorized',
        message: 'Invalid tenant API key',
        request_id: request.traceId,
      });
      return;
    }
    if (!tenant.isActive) {
      await reply.code(403).send({
        error: 'Forbidden',
        message: 'Tenant is inactive',
        request_id: request.traceId,
      });
      return;
    }
    request.tenant = tenant;
  }

  // Tenant Ingestion Pipeline
  app.post<{ Body: IngestEventPayload }>(
    '/v1/events',
    {
      preValidation: requireTenant,
      schema: {
        body: ingestBodySchema,
      },
    },
    async (request, reply) => {
      const tenant = request.tenant!;

      if (Number.isNaN(Date.parse(request.body.occurred_at))) {
        return reply.code(400).send({
          error: 'Bad Request',
          message: 'occurred_at must be a valid ISO-8601 timestamp',
          request_id: request.traceId,
        });
      }

      let degradedMode = false;

      // 2. Per-tenant token-bucket rate limiting via Redis
      try {
        const rl = await redis.consumeTokenBucket(
          tenant.id,
          tenant.rateLimitCapacity,
          tenant.rateLimitRefillPerSec,
        );
        reply.header('X-RateLimit-Limit', rl.limit);
        reply.header('X-RateLimit-Remaining', rl.remaining);
        reply.header('X-RateLimit-Reset', rl.resetAfterSeconds);

        if (!rl.allowed) {
          metrics.rateLimitRejectedTotal.inc({ tenant_id: tenant.id });
          reply.header('Retry-After', Math.max(1, rl.resetAfterSeconds));
          return reply.code(429).send({
            error: 'Too Many Requests',
            message: 'Tenant rate limit exceeded',
            retry_after_seconds: Math.max(1, rl.resetAfterSeconds),
            request_id: request.traceId,
          });
        }
      } catch (err) {
        if (!(err instanceof RedisUnavailableError)) throw err;
        if (config.REDIS_POLICY_INGEST === 'fail-closed') {
          metrics.redisDegradedTotal.inc({
            route: '/v1/events',
            policy: 'fail-closed',
            action: 'reject_503',
          });
          return reply.code(503).send({
            error: 'Service Unavailable',
            message: 'Rate limiter unavailable (fail-closed policy)',
            request_id: request.traceId,
          });
        }
        degradedMode = true;
        metrics.redisDegradedTotal.inc({
          route: '/v1/events',
          policy: 'fail-open',
          action: 'allow_without_ratelimit',
        });
      }

      // 3. Redis deduplication lease (fast hot-path retry guard)
      if (!degradedMode) {
        try {
          const lease = await redis.acquireDedupLease(
            tenant.id,
            request.body.event_id,
            config.DEDUP_LEASE_TTL_SECONDS,
          );
          if (!lease.acquired) {
            metrics.eventsDeduplicatedTotal.inc({ tenant_id: tenant.id, layer: 'redis_lease' });
            return reply.code(202).send({
              status: 'accepted',
              deduplicated: true,
              dedup_layer: 'redis_lease',
              event_id: request.body.event_id,
              request_id: request.traceId,
            });
          }
        } catch (err) {
          if (!(err instanceof RedisUnavailableError)) throw err;
          if (config.REDIS_POLICY_INGEST === 'fail-closed') {
            metrics.redisDegradedTotal.inc({
              route: '/v1/events',
              policy: 'fail-closed',
              action: 'reject_503',
            });
            return reply.code(503).send({
              error: 'Service Unavailable',
              message: 'Deduplication lease store unavailable (fail-closed policy)',
              request_id: request.traceId,
            });
          }
          degradedMode = true;
          metrics.redisDegradedTotal.inc({
            route: '/v1/events',
            policy: 'fail-open',
            action: 'fallback_to_postgres_unique',
          });
        }
      }

      if (degradedMode) {
        reply.header('X-Degraded-Mode', 'redis-unavailable');
      }

      // 4. Durable PostgreSQL queue insert (UNIQUE(tenant_id, event_id) enforces idempotency even when Redis is down)
      const enqueued = await storage.enqueueEvent({
        tenantId: tenant.id,
        event: request.body,
        requestId: request.traceId,
        maxAttempts: config.WORKER_MAX_ATTEMPTS,
      });

      if (enqueued.duplicate) {
        metrics.eventsDeduplicatedTotal.inc({ tenant_id: tenant.id, layer: 'postgres_unique' });
        return reply.code(202).send({
          status: 'accepted',
          deduplicated: true,
          dedup_layer: 'postgres_unique',
          event_id: request.body.event_id,
          request_id: request.traceId,
        });
      }

      metrics.eventsIngestedTotal.inc({ tenant_id: tenant.id, event_type: request.body.event_type });
      return reply.code(202).send({
        status: 'accepted',
        deduplicated: false,
        queue_id: enqueued.queueId,
        event_id: request.body.event_id,
        request_id: request.traceId,
        degraded: degradedMode,
      });
    },
  );

  // Admin auth helper
  async function requireAdmin(request: FastifyRequest, reply: FastifyReply): Promise<void> {
    const adminKey = request.headers['x-admin-key'];
    if (typeof adminKey !== 'string' || adminKey !== config.ADMIN_API_KEY) {
      await reply.code(401).send({
        error: 'Unauthorized',
        message: 'Invalid or missing X-Admin-Key',
        request_id: request.traceId,
      });
    }
  }

  // Admin DLQ: List
  app.get<{
    Querystring: { tenant_id?: string; status?: DlqStatus; event_type?: string; limit?: string; offset?: string };
  }>(
    '/v1/admin/dlq',
    { preHandler: requireAdmin },
    async (request) => {
      const items = await storage.listDlq({
        tenantId: request.query.tenant_id,
        status: request.query.status,
        eventType: request.query.event_type,
        limit: request.query.limit ? Number(request.query.limit) : 50,
        offset: request.query.offset ? Number(request.query.offset) : 0,
      });
      return { count: items.length, items };
    },
  );

  // Admin DLQ: Inspect single item
  app.get<{ Params: { id: string } }>(
    '/v1/admin/dlq/:id',
    { preHandler: requireAdmin },
    async (request, reply) => {
      const item = await storage.getDlqById(request.params.id);
      if (!item) {
        return reply.code(404).send({ error: 'Not Found', message: 'DLQ event not found', request_id: request.traceId });
      }
      return item;
    },
  );

  // Admin DLQ: Redact / Patch payload
  app.patch<{
    Params: { id: string };
    Body: {
      redact_fields?: string[];
      patch_payload?: Record<string, unknown>;
      patched_by: string;
      patch_notes?: string;
    };
  }>(
    '/v1/admin/dlq/:id',
    {
      preHandler: requireAdmin,
      schema: { body: dlqPatchBodySchema },
    },
    async (request, reply) => {
      const updated = await storage.patchDlqEvent(request.params.id, {
        redactFields: request.body.redact_fields,
        patchPayload: request.body.patch_payload,
        patchedBy: request.body.patched_by,
        patchNotes: request.body.patch_notes,
      });
      if (!updated) {
        return reply.code(404).send({ error: 'Not Found', message: 'DLQ event not found', request_id: request.traceId });
      }
      return updated;
    },
  );

  // Admin DLQ: Safe batch replay (coordinated with Redis lock; fail-closed by default when Redis is unavailable)
  app.post<{ Body: { ids: string[]; max_batch_size?: number } }>(
    '/v1/admin/dlq/replay',
    {
      preHandler: requireAdmin,
      schema: { body: dlqReplayBodySchema },
    },
    async (request, reply) => {
      let lockAcquired = false;
      const lockKey = 'dlq-replay-batch';

      try {
        lockAcquired = await redis.acquireLock(lockKey, 15);
        if (!lockAcquired) {
          return reply.code(409).send({
            error: 'Conflict',
            message: 'Another DLQ replay batch is currently in progress',
            request_id: request.traceId,
          });
        }
      } catch (err) {
        if (!(err instanceof RedisUnavailableError)) throw err;
        if (config.REDIS_POLICY_ADMIN_REPLAY === 'fail-closed') {
          metrics.redisDegradedTotal.inc({
            route: '/v1/admin/dlq/replay',
            policy: 'fail-closed',
            action: 'reject_503',
          });
          return reply.code(503).send({
            error: 'Service Unavailable',
            message: 'Replay coordination lock unavailable (fail-closed policy)',
            request_id: request.traceId,
          });
        }
        metrics.redisDegradedTotal.inc({
          route: '/v1/admin/dlq/replay',
          policy: 'fail-open',
          action: 'proceed_with_db_lock',
        });
        reply.header('X-Degraded-Mode', 'redis-unavailable');
      }

      try {
        const result = await storage.replayDlqBatch(request.body.ids, request.body.max_batch_size ?? 100);
        if (result.replayed > 0) {
          metrics.dlqReplayedTotal.inc({ tenant_id: 'batch' }, result.replayed);
        }
        return result;
      } finally {
        if (lockAcquired) {
          await redis.releaseLock(lockKey);
        }
      }
    },
  );

  return app;
}
