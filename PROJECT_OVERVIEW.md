# FTEI — Fault-Tolerant Event Ingestion & Async Processing Service

## 1. What This Project Is

**FTEI** is a multi-tenant, fault-tolerant event ingestion API and asynchronous worker service built with **TypeScript (Node.js 22 / Fastify v5)**, **PostgreSQL 16**, and **Redis 7**, packaged with **Docker Compose** and **k6** for load testing.

It is designed around one core guarantee: **once an event is accepted with `202 Accepted`, it will not be lost—even if workers crash mid-batch or Redis goes down—and its side effects will be applied at most once per `(tenant_id, event_id)`**.

---

## 2. High-Level Architecture & Data Flow

```mermaid
flowchart LR
  Client["Tenant Client"] -->|"POST /v1/events\nX-Api-Key + X-Request-Id"| API["Fastify Ingestion API"]
  API -->|"1. Auth & Strict JSON Schema"| PG[("PostgreSQL 16")]
  API -->|"2. Atomic Token Bucket\n+ Dedup Lease"| Redis[("Redis 7")]
  API -->|"3. Durable Enqueue\n202 Accepted"| PG
  Worker["Async Workers\n(FOR UPDATE SKIP LOCKED)"] -->|"4. Claim Lease & Process"| PG
  Worker -->|"5a. Idempotent Upsert\nON CONFLICT"| PG
  Worker -->|"5b. Backoff + Jitter -> DLQ"| DLQ["DLQ Table + Admin API / CLI"]
  Prom["Prometheus /metrics"] --> API
```

### Step-by-Step: What Happens During a Request

1. **Request Tracing (`X-Request-Id`)**
   - Every incoming request checks for an `X-Request-Id` header (up to 128 chars) or generates a UUIDv4.
   - This `traceId` is echoed on the HTTP response header `X-Request-Id` and persisted on the queued row, processed row, and any DLQ record for end-to-end correlation.
2. **Tenant Authentication (`preValidation`)**
   - Before body schema validation runs, `requireTenant` extracts `X-Api-Key` or `Authorization: Bearer <key>`, hashes it with SHA-256, and looks up the tenant in `tenants`.
   - Missing/invalid keys return `401 Unauthorized`; disabled tenants (`is_active = false`) return `403 Forbidden`.
3. **Strict Schema Validation**
   - Fastify's Ajv validator enforces `additionalProperties: false` and requires `event_id` (`^[a-zA-Z0-9._:-]+$`), `event_type`, ISO-8601 `occurred_at`, and `payload` (object), rejecting malformed or unknown fields with `400 Bad Request`.
4. **Per-Tenant Token-Bucket Rate Limiting (Redis Lua)**
   - `IoRedisCoordClient.consumeTokenBucket` runs an atomic Lua script (`TOKEN_BUCKET_LUA`) against `rl:tb:<tenant_id>`.
   - It calculates elapsed refill since `last_refill_ms`, caps tokens at `rateLimitCapacity`, consumes 1 token, sets `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset`, and returns `429 Too Many Requests` with `Retry-After` if empty.
5. **Two-Layer Deduplication & Durable `202 Accepted` Queueing**
   - **Layer 1 (Hot Path — Redis Lease)**: `SET dedup:<tenant_id>:<event_id> 1 EX <ttl> NX` catches rapid client retries in O(1) without hitting PostgreSQL writes.
   - **Layer 2 (Durable Source of Truth — PostgreSQL)**: `INSERT INTO event_queue (...) ON CONFLICT (tenant_id, event_id) DO NOTHING`. Even if the Redis lease expired or Redis is down, PostgreSQL guarantees duplicate `(tenant_id, event_id)` events are never double-enqueued.
6. **Async Processing & Exactly-Once-Effect**
   - Workers poll `event_queue` using `FOR UPDATE SKIP LOCKED`, claiming rows that are either `pending` (with `next_run_at <= NOW()`) or `processing` with an expired lease (`locked_until <= NOW()`).
   - On success, `completeEventIdempotently` runs a single PostgreSQL transaction:
     1. `INSERT INTO processed_events ... ON CONFLICT (tenant_id, event_id) DO NOTHING`
     2. If newly inserted and `entity_id` is present, `INSERT INTO entity_aggregates ... ON CONFLICT (tenant_id, entity_id) DO UPDATE ... WHERE entity_aggregates.last_event_id <> EXCLUDED.last_event_id`
     3. `UPDATE event_queue SET status = 'completed'`
7. **Retries, Exponential Backoff + Jitter, and DLQ**
   - If processing throws an error and `attempts < maxAttempts`, `computeBackoffMs` computes equal-jitter exponential backoff (`0.5 * exp + rand * 0.5 * exp`, capped at `WORKER_BACKOFF_MAX_MS`) and schedules `next_run_at`.
   - Once `attempts >= maxAttempts`, `moveToDlq` atomically marks the queue item `dead_lettered` and inserts it into `dlq_events`.

---

## 3. Key Architectural Approaches & Why

| Decision | Approach Taken | Why |
| :--- | :--- | :--- |
| **Queue Durability** | PostgreSQL `event_queue` with `FOR UPDATE SKIP LOCKED` instead of Redis-only queues | Guarantees zero data loss on Redis restarts/outages and keeps enqueueing + deduplication transactional. |
| **Dual-Layer Dedup** | Redis `SET NX EX` lease + PostgreSQL `UNIQUE(tenant_id, event_id)` | Redis absorbs high-frequency retry storms cheaply; PostgreSQL enforces correctness even when Redis is unavailable or TTLs expire. |
| **Storage Abstraction** | `StorageAdapter` & `RedisCoordClient` interfaces with `PostgresStorageAdapter` / `InMemoryStorageAdapter` and `IoRedisCoordClient` / `InMemoryRedisCoordClient` | Keeps production SQL (`FOR UPDATE SKIP LOCKED`, `ON CONFLICT`, transactions) clean while enabling fast, deterministic Vitest tests, local HTTP benchmarks, and crash-recovery simulations without external daemons. |
| **Per-Route Degraded Mode** | Explicit `fail-open` vs `fail-closed` env policies per route | Allows `POST /v1/events` to stay available (`fail-open`, falling back to PG uniqueness) while keeping `POST /v1/admin/dlq/replay` safe (`fail-closed` without distributed lock). |
| **DLQ Redaction & Replay** | `PATCH /v1/admin/dlq/:id` + `POST /v1/admin/dlq/replay` + CLI (`src/cli/dlq.ts`) | Lets operators scrub PII (`[REDACTED]`) and fix bad fields with an audit trail (`patched_by`, `redacted_at`, `patch_notes`) before safely re-queueing batches (`FOR UPDATE SKIP LOCKED` + `status = 'pending'` guard). |

---

## 4. Repository Map

- **API & Server**: [src/api/app.ts](file:///e:/FTEI/src/api/app.ts), [src/server.ts](file:///e:/FTEI/src/server.ts), [src/config.ts](file:///e:/FTEI/src/config.ts), [src/types.ts](file:///e:/FTEI/src/types.ts)
- **Database Layer**: [src/db/schema.sql](file:///e:/FTEI/src/db/schema.sql), [src/db/storage.ts](file:///e:/FTEI/src/db/storage.ts), [src/db/postgres.ts](file:///e:/FTEI/src/db/postgres.ts), [src/db/in-memory.ts](file:///e:/FTEI/src/db/in-memory.ts), [src/db/migrate.ts](file:///e:/FTEI/src/db/migrate.ts)
- **Redis Coordination**: [src/redis/client.ts](file:///e:/FTEI/src/redis/client.ts)
- **Worker & DLQ CLI**: [src/worker/processor.ts](file:///e:/FTEI/src/worker/processor.ts), [src/worker.ts](file:///e:/FTEI/src/worker.ts), [src/cli/dlq.ts](file:///e:/FTEI/src/cli/dlq.ts)
- **Observability & Docs**: [src/metrics.ts](file:///e:/FTEI/src/metrics.ts), [docs/degraded-mode.md](file:///e:/FTEI/docs/degraded-mode.md), [README.md](file:///e:/FTEI/README.md)
- **Tests, Demo & Benchmarks**: [tests/ftei.test.ts](file:///e:/FTEI/tests/ftei.test.ts), [src/demo.ts](file:///e:/FTEI/src/demo.ts), [benchmarks/run-local-bench.ts](file:///e:/FTEI/benchmarks/run-local-bench.ts), [benchmarks/crash-recovery-test.ts](file:///e:/FTEI/benchmarks/crash-recovery-test.ts), [benchmarks/load-test.js](file:///e:/FTEI/benchmarks/load-test.js), [benchmarks/REPORT.md](file:///e:/FTEI/benchmarks/REPORT.md)
- **Containers**: [Dockerfile](file:///e:/FTEI/Dockerfile), [docker-compose.yml](file:///e:/FTEI/docker-compose.yml)

---

## 5. How to Run

### Local (No Docker/PG/Redis Required)
- `npm run demo` — Boots the Fastify API + `EventWorker` and runs an end-to-end live walkthrough (health, ingestion, dedup, DLQ failure/redaction/replay, Redis-down degraded mode, Prometheus `/metrics`).
- `npm test` — Runs the 11-test Vitest suite.
- `npm run bench:local` — Runs 2,000 concurrent HTTP requests against the Fastify server and reports RPS and p50/p95/p99 latency.
- `npm run bench:crash` — Runs the zero-loss worker crash-recovery simulation.

### Full Stack (Docker Compose + PostgreSQL + Redis + k6)
```bash
docker compose up --build -d
docker compose --profile bench run --rm k6
```

