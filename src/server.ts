import { loadConfig } from './config.js';
import { PostgresStorageAdapter } from './db/postgres.js';
import { ServiceMetrics } from './metrics.js';
import { IoRedisCoordClient } from './redis/client.js';
import { buildApp } from './api/app.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const storage = new PostgresStorageAdapter(config.DATABASE_URL);
  await storage.init();

  const redis = new IoRedisCoordClient(config.REDIS_URL);
  const metrics = new ServiceMetrics(true);
  const app = buildApp({ config, storage, redis, metrics });

  const shutdown = async (signal: string) => {
    app.log.info(`Received ${signal}, shutting down API server...`);
    await app.close();
    await redis.close();
    await storage.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  await app.listen({ port: config.PORT, host: config.HOST });
}

main().catch((err) => {
  console.error('Failed to start API server:', err);
  process.exit(1);
});

