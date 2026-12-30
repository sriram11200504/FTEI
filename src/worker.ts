import { loadConfig } from './config.js';
import { PostgresStorageAdapter } from './db/postgres.js';
import { ServiceMetrics } from './metrics.js';
import { EventWorker } from './worker/processor.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const storage = new PostgresStorageAdapter(config.DATABASE_URL);
  await storage.init();

  const metrics = new ServiceMetrics(true);
  const worker = new EventWorker({ config, storage, metrics });

  const shutdown = async (signal: string) => {
    console.log(`[${worker.workerId}] Received ${signal}, stopping worker...`);
    await worker.stop();
    await storage.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  console.log(`[${worker.workerId}] Started polling PostgreSQL event_queue...`);
  worker.start();
}

main().catch((err) => {
  console.error('Worker failed:', err);
  process.exit(1);
});

