import { loadConfig } from '../config.js';
import { PostgresStorageAdapter } from './postgres.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const storage = new PostgresStorageAdapter(config.DATABASE_URL);
  try {
    await storage.init();
    await storage.upsertTenant({
      id: 'tenant-acme',
      name: 'Acme Corp',
      apiKey: 'acme-api-key-123',
      rateLimitCapacity: config.RATE_LIMIT_CAPACITY,
      rateLimitRefillPerSec: config.RATE_LIMIT_REFILL_PER_SEC,
    });
    await storage.upsertTenant({
      id: 'tenant-beta',
      name: 'Beta Labs',
      apiKey: 'beta-api-key-456',
      rateLimitCapacity: 50,
      rateLimitRefillPerSec: 25,
    });
    console.log('Database schema migrated and default tenants seeded.');
  } finally {
    await storage.close();
  }
}

main().catch((err) => {
  console.error('Migration failed:', err);
  process.exit(1);
});

