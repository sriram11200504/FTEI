import { buildApp } from './api/app.js';
import { loadConfig } from './config.js';
import { InMemoryStorageAdapter } from './db/in-memory.js';
import { ServiceMetrics } from './metrics.js';
import { InMemoryRedisCoordClient } from './redis/client.js';
import { EventWorker } from './worker/processor.js';

async function runDemo(): Promise<void> {
  const config = loadConfig({
    NODE_ENV: 'development',
    PORT: 3000,
    LOG_LEVEL: 'silent',
    RATE_LIMIT_CAPACITY: 5,
    RATE_LIMIT_REFILL_PER_SEC: 2,
    WORKER_POLL_INTERVAL_MS: 50,
    WORKER_MAX_ATTEMPTS: 2,
    WORKER_BACKOFF_BASE_MS: 20,
    WORKER_BACKOFF_MAX_MS: 100,
  });

  const storage = new InMemoryStorageAdapter();
  await storage.upsertTenant({
    id: 'tenant-acme',
    name: 'Acme Corp',
    apiKey: 'acme-api-key-123',
    rateLimitCapacity: 5,
    rateLimitRefillPerSec: 2,
  });

  const redis = new InMemoryRedisCoordClient();
  const metrics = new ServiceMetrics(false);
  const app = buildApp({ config, storage, redis, metrics });
  const worker = new EventWorker({ config, storage, metrics });

  const baseUrl = await app.listen({ port: 0, host: '127.0.0.1' });
  worker.start();

  console.log(`=== FTEI Live Demo Started on ${baseUrl} ===\n`);

  try {
    // 1. Health Check
    const healthRes = await fetch(`${baseUrl}/health`);
    console.log('1. GET /health:', healthRes.status, await healthRes.json());

    // 2. Ingest a valid event
    const eventBody = {
      event_id: 'demo-evt-001',
      event_type: 'order.created',
      occurred_at: new Date().toISOString(),
      entity_id: 'order-900',
      payload: { amount_cents: 1999, currency: 'USD' },
    };
    const ingest1 = await fetch(`${baseUrl}/v1/events`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': 'acme-api-key-123',
        'X-Request-Id': 'demo-trace-001',
      },
      body: JSON.stringify(eventBody),
    });
    console.log('2. POST /v1/events (new):', ingest1.status, 'X-Request-Id:', ingest1.headers.get('x-request-id'), await ingest1.json());

    // 3. Duplicate retry (caught by Redis dedup lease)
    const ingestDup = await fetch(`${baseUrl}/v1/events`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': 'acme-api-key-123',
        'X-Request-Id': 'demo-trace-001-retry',
      },
      body: JSON.stringify(eventBody),
    });
    console.log('3. POST /v1/events (retry):', ingestDup.status, await ingestDup.json());

    // 4. Failing event -> routed to DLQ -> inspected, redacted/patched, and replayed
    const failRes = await fetch(`${baseUrl}/v1/events`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': 'acme-api-key-123',
      },
      body: JSON.stringify({
        event_id: 'demo-evt-fail',
        event_type: 'user.signup',
        occurred_at: new Date().toISOString(),
        entity_id: 'user-42',
        payload: { email: 'secret@example.com', force_fail: true },
      }),
    });
    console.log('4. POST /v1/events (forced fail):', failRes.status, await failRes.json());

    // Wait for worker retries to exhaust and route to DLQ
    await new Promise((r) => setTimeout(r, 350));

    const dlqList = await fetch(`${baseUrl}/v1/admin/dlq?status=pending`, {
      headers: { 'X-Admin-Key': config.ADMIN_API_KEY },
    }).then((r) => r.json() as Promise<{ count: number; items: Array<{ id: string }> }>);
    console.log('5. GET /v1/admin/dlq:', dlqList);

    const dlqId = dlqList.items[0].id;
    const patched = await fetch(`${baseUrl}/v1/admin/dlq/${dlqId}`, {
      method: 'PATCH',
      headers: {
        'Content-Type': 'application/json',
        'X-Admin-Key': config.ADMIN_API_KEY,
      },
      body: JSON.stringify({
        redact_fields: ['email'],
        patch_payload: { force_fail: false },
        patched_by: 'demo-operator',
        patch_notes: 'Redacted email and cleared force_fail',
      }),
    }).then((r) => r.json());
    console.log('6. PATCH /v1/admin/dlq/:id:', patched);

    const replayed = await fetch(`${baseUrl}/v1/admin/dlq/replay`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Admin-Key': config.ADMIN_API_KEY,
      },
      body: JSON.stringify({ ids: [dlqId] }),
    }).then((r) => r.json());
    console.log('7. POST /v1/admin/dlq/replay:', replayed);

    await new Promise((r) => setTimeout(r, 200));

    // 5. Degraded Mode (Redis unavailable)
    redis.setAvailable(false);
    const degradedIngest = await fetch(`${baseUrl}/v1/events`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': 'acme-api-key-123',
      },
      body: JSON.stringify({
        event_id: 'demo-evt-degraded',
        event_type: 'order.shipped',
        occurred_at: new Date().toISOString(),
        payload: { carrier: 'ups' },
      }),
    });
    console.log(
      '8. POST /v1/events (Redis down, fail-open):',
      degradedIngest.status,
      'X-Degraded-Mode:',
      degradedIngest.headers.get('x-degraded-mode'),
      await degradedIngest.json(),
    );

    const degradedReplay = await fetch(`${baseUrl}/v1/admin/dlq/replay`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Admin-Key': config.ADMIN_API_KEY,
      },
      body: JSON.stringify({ ids: [dlqId] }),
    });
    console.log('9. POST /v1/admin/dlq/replay (Redis down, fail-closed):', degradedReplay.status, await degradedReplay.json());

    await new Promise((r) => setTimeout(r, 150));

    // 6. Prometheus Metrics snapshot
    const metricsText = await fetch(`${baseUrl}/metrics`).then((r) => r.text());
    const relevantMetrics = metricsText
      .split('\n')
      .filter((line) => line.startsWith('ftei_') && !line.startsWith('#'))
      .slice(0, 15);
    console.log('10. GET /metrics (sample lines):\n' + relevantMetrics.join('\n'));
  } finally {
    await worker.stop();
    await app.close();
    console.log('\n=== FTEI Live Demo Stopped Cleanly ===');
  }
}

runDemo().catch((err) => {
  console.error('Demo failed:', err);
  process.exit(1);
});

