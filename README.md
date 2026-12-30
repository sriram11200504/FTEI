# Fault-Tolerant Event Ingestion & Async Processing Service (FTEI)

A production-oriented TypeScript (Node.js / Fastify), PostgreSQL, and Redis event ingestion and async processing service featuring per-tenant token-bucket rate limiting, exactly-once-effect semantics, exponential backoff with jitter, Dead-Letter Queue (DLQ) inspection/redaction/replay tooling, degraded-mode resilience, Prometheus metrics, Docker Compose, and k6 load testing.

## Architecture

1. **Ingestion Pipeline (`POST /v1/events`)**:
   - Authenticates tenants via `X-Api-Key` or `Authorization: Bearer <key>` (SHA-256 hashed in `tenants`).
   - Validates payloads against strict JSON Schema (`additionalProperties: false`).
   - Enforces per-tenant token-bucket rate limiting via an atomic Redis Lua script (`429 Too Many Requests` + `Retry-After`).
   - Acquires a short-lived Redis deduplication lease (`SET NX EX`) and persists to PostgreSQL `event_queue` (`202 Accepted`) with `X-Request-Id` tracing.
2. **Exactly-Once-Effect Semantics**:
   - Retries are deduplicated by `(tenant_id, event_id)` at both the Redis lease layer and PostgreSQL `UNIQUE (tenant_id, event_id)` constraint.
   - Consumers claim batches using `FOR UPDATE SKIP LOCKED` with lease timeouts (`locked_until`), and commit side effects inside a single PostgreSQL transaction using `ON CONFLICT (tenant_id, event_id) DO NOTHING` (`processed_events`) and `ON CONFLICT (tenant_id, entity_id) DO UPDATE` (`entity_aggregates`).
3. **DLQ & Replay Tooling**:
   - Failed events retry with bounded exponential backoff + jitter (`computeBackoffMs`).
   - Exhausted events route to `dlq_events`.
   - Admin HTTP endpoints (`/v1/admin/dlq`, `/v1/admin/dlq/:id`, `/v1/admin/dlq/replay`) and CLI (`npm run dlq -- ...`) support inspecting, redacting PII fields, patching payloads, and safely replaying batches.
4. **Degraded-Mode & Metrics**:
   - Configurable `fail-open` vs `fail-closed` policies per route when Redis is unavailable (see [docs/degraded-mode.md](docs/degraded-mode.md)).
   - Prometheus metrics at `GET /metrics` (`ftei_queue_lag_events`, `ftei_queue_lag_seconds`, `ftei_dlq_depth`, `ftei_http_request_duration_seconds`, etc.).

## Quick Start (Docker Compose + k6)

```bash
docker compose up --build -d
docker compose --profile bench run --rm k6
```

## Local Development & Verification

```bash
npm install
npm run build
npm test
npm run bench:local
npm run bench:crash
```

## DLQ CLI Examples

```bash
npm run dlq -- list --status pending
npm run dlq -- inspect <dlq-id>
npm run dlq -- redact <dlq-id> --fields email,ssn --by oncall-sre --notes "PII scrub"
npm run dlq -- patch <dlq-id> --payload '{"force_fail":false}' --by oncall-sre
npm run dlq -- replay --ids <dlq-id-1>,<dlq-id-2> --max-batch 50
```

