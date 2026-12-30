import { buildApp } from '../src/api/app.js';
import { loadConfig } from '../src/config.js';
import { InMemoryStorageAdapter } from '../src/db/in-memory.js';
import { ServiceMetrics } from '../src/metrics.js';
import { InMemoryRedisCoordClient } from '../src/redis/client.js';

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[idx];
}

async function main(): Promise<void> {
  const config = loadConfig({
    NODE_ENV: 'production',
    PORT: 3000,
    LOG_LEVEL: 'silent',
    RATE_LIMIT_CAPACITY: 100000,
    RATE_LIMIT_REFILL_PER_SEC: 100000,
  });
  const storage = new InMemoryStorageAdapter();
  await storage.upsertTenant({
    id: 'bench-tenant',
    name: 'Benchmark Tenant',
    apiKey: 'bench-key',
    rateLimitCapacity: 100000,
    rateLimitRefillPerSec: 100000,
  });
  const redis = new InMemoryRedisCoordClient();
  const metrics = new ServiceMetrics(false);
  const app = buildApp({ config, storage, redis, metrics });

  const address = await app.listen({ port: 0, host: '127.0.0.1' });
  const totalRequests = 2000;
  const concurrency = 25;
  const latenciesMs: number[] = [];
  let status202 = 0;
  let otherStatus = 0;

  let nextIdx = 0;
  const startWall = performance.now();

  async function worker(): Promise<void> {
    while (true) {
      const i = nextIdx++;
      if (i >= totalRequests) break;
      const t0 = performance.now();
      const res = await fetch(`${address}/v1/events`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Api-Key': 'bench-key',
          'X-Request-Id': `bench-req-${i}`,
        },
        body: JSON.stringify({
          event_id: `bench-evt-${i}`,
          event_type: 'benchmark.event',
          occurred_at: '2026-12-29T12:00:00Z',
          entity_id: `entity-${i % 50}`,
          payload: { seq: i, ok: true },
        }),
      });
      latenciesMs.push(performance.now() - t0);
      if (res.status === 202) status202++;
      else otherStatus++;
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const elapsedSec = (performance.now() - startWall) / 1000;
  latenciesMs.sort((a, b) => a - b);

  const summary = {
    totalRequests,
    concurrency,
    elapsedSeconds: Number(elapsedSec.toFixed(3)),
    rps: Number((totalRequests / elapsedSec).toFixed(1)),
    status202,
    otherStatus,
    latencyMs: {
      p50: Number(percentile(latenciesMs, 50).toFixed(2)),
      p95: Number(percentile(latenciesMs, 95).toFixed(2)),
      p99: Number(percentile(latenciesMs, 99).toFixed(2)),
      max: Number((latenciesMs[latenciesMs.length - 1] ?? 0).toFixed(2)),
    },
  };

  console.log(JSON.stringify(summary, null, 2));
  await app.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
