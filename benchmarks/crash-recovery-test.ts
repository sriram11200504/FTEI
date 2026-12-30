import { loadConfig } from '../src/config.js';
import { InMemoryStorageAdapter } from '../src/db/in-memory.js';
import { ServiceMetrics } from '../src/metrics.js';
import { EventWorker } from '../src/worker/processor.js';

async function main(): Promise<void> {
  const config = loadConfig({
    NODE_ENV: 'test',
    LOG_LEVEL: 'silent',
    WORKER_BATCH_SIZE: 10,
    WORKER_LEASE_SECONDS: 1, // short lease for fast crash-recovery test
    WORKER_MAX_ATTEMPTS: 5,
  });

  const storage = new InMemoryStorageAdapter();
  await storage.upsertTenant({ id: 'tenant-crash', name: 'Crash Test', apiKey: 'crash-key' });
  const metrics = new ServiceMetrics(false);

  const totalEvents = 50;
  for (let i = 0; i < totalEvents; i++) {
    await storage.enqueueEvent({
      tenantId: 'tenant-crash',
      requestId: `req-crash-${i}`,
      maxAttempts: config.WORKER_MAX_ATTEMPTS,
      event: {
        event_id: `crash-evt-${i}`,
        event_type: 'order.created',
        occurred_at: '2026-12-29T12:00:00Z',
        entity_id: `order-${i % 10}`,
        payload: { seq: i },
      },
    });
  }

  // Simulate Worker A claiming a batch of 10 events and crashing mid-flight before completing them
  const crashedWorkerId = 'worker-A-crashed';
  const claimedByA = await storage.claimBatch(crashedWorkerId, 10, config.WORKER_LEASE_SECONDS);
  if (claimedByA.length !== 10) {
    throw new Error(`Expected Worker A to claim 10 events, got ${claimedByA.length}`);
  }

  // Wait for Worker A's 1s lease to expire
  await new Promise((resolve) => setTimeout(resolve, 1150));

  // Start Worker B to recover all expired-lease events + remaining pending events
  const workerB = new EventWorker({
    workerId: 'worker-B-recovery',
    config,
    storage,
    metrics,
  });

  let batches = 0;
  while (true) {
    const count = await workerB.processBatchOnce();
    if (count === 0) break;
    batches++;
  }

  const stats = await storage.getQueueStats();
  let verifiedAll = true;
  for (let i = 0; i < totalEvents; i++) {
    const processed = await storage.getProcessedEvent('tenant-crash', `crash-evt-${i}`);
    if (!processed) verifiedAll = false;
  }

  const result = {
    totalEvents,
    claimedBeforeCrash: claimedByA.length,
    recoveryBatches: batches,
    completedCount: stats.completedCount,
    remainingLagEvents: stats.lagEvents,
    dlqDepth: stats.dlqDepth,
    zeroLossVerified: verifiedAll && stats.completedCount === totalEvents && stats.lagEvents === 0,
  };

  console.log(JSON.stringify(result, null, 2));
  if (!result.zeroLossVerified) {
    process.exit(1);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

