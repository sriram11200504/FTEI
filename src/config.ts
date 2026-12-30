import { z } from 'zod';

export type DegradedModePolicy = 'fail-open' | 'fail-closed';

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  PORT: z.coerce.number().int().positive().default(3000),
  HOST: z.string().default('0.0.0.0'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),

  DATABASE_URL: z.string().default('postgres://ftei:ftei@localhost:5432/ftei'),
  REDIS_URL: z.string().default('redis://localhost:6379'),
  ADMIN_API_KEY: z.string().min(1).default('admin-secret-key'),

  // Rate limiting defaults (token bucket)
  RATE_LIMIT_CAPACITY: z.coerce.number().int().positive().default(100),
  RATE_LIMIT_REFILL_PER_SEC: z.coerce.number().positive().default(50),

  // Deduplication lease TTL in Redis (seconds)
  DEDUP_LEASE_TTL_SECONDS: z.coerce.number().int().positive().default(300),

  // Worker settings
  WORKER_BATCH_SIZE: z.coerce.number().int().positive().default(25),
  WORKER_POLL_INTERVAL_MS: z.coerce.number().int().positive().default(200),
  WORKER_LEASE_SECONDS: z.coerce.number().int().positive().default(30),
  WORKER_MAX_ATTEMPTS: z.coerce.number().int().positive().default(5),
  WORKER_BACKOFF_BASE_MS: z.coerce.number().int().positive().default(250),
  WORKER_BACKOFF_MAX_MS: z.coerce.number().int().positive().default(30000),

  // Degraded-mode policy when Redis is unavailable
  REDIS_POLICY_INGEST: z.enum(['fail-open', 'fail-closed']).default('fail-open'),
  REDIS_POLICY_ADMIN_REPLAY: z.enum(['fail-open', 'fail-closed']).default('fail-closed'),
  REDIS_POLICY_HEALTH: z.enum(['fail-open', 'fail-closed']).default('fail-open'),
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(overrides: Partial<Record<keyof AppConfig, unknown>> = {}): AppConfig {
  const merged = { ...process.env, ...overrides };
  return envSchema.parse(merged);
}

