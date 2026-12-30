# Degraded-Mode Behavior (Redis Unavailable)

This service separates **hot-path coordination** (Redis) from **durable state** (PostgreSQL). When Redis becomes unavailable, each route follows an explicit, configurable policy (`fail-open` or `fail-closed`), emits `X-Degraded-Mode: redis-unavailable` when operating in degraded mode, and increments `ftei_redis_degraded_total{route, policy, action}` in Prometheus.

## Policy Matrix

| Route / Operation | Default Policy | Env Var | Behavior When Redis Is Unavailable | Safety & Invariant Guarantee |
| :--- | :--- | :--- | :--- | :--- |
| `POST /v1/events` (Ingestion) | `fail-open` | `REDIS_POLICY_INGEST` | Skips Redis token-bucket rate limiting and Redis dedup lease; falls back to PostgreSQL `UNIQUE (tenant_id, event_id)` + `ON CONFLICT DO NOTHING`. Adds `X-Degraded-Mode: redis-unavailable`. | **Zero data loss & exactly-once maintained** via PostgreSQL unique constraint. Rate limiting is temporarily bypassed. If set to `fail-closed`, returns `503 Service Unavailable`. |
| `POST /v1/admin/dlq/replay` | `fail-closed` | `REDIS_POLICY_ADMIN_REPLAY` | Returns `503 Service Unavailable` (`Replay coordination lock unavailable`). | Prevents uncoordinated concurrent batch replays across multiple API instances during an outage. If set to `fail-open`, relies on PostgreSQL `FOR UPDATE SKIP LOCKED`. |
| `GET /health` | `fail-open` | `REDIS_POLICY_HEALTH` | Returns `200 OK` with `{"status": "degraded", "postgres": "ok", "redis": "unavailable"}` so load balancers keep routing ingestion traffic. | Returns `503 Service Unavailable` if PostgreSQL is down, or if `REDIS_POLICY_HEALTH=fail-closed`. |

## Observability

- **Header**: `X-Degraded-Mode: redis-unavailable`
- **Prometheus Counter**: `ftei_redis_degraded_total{route, policy, action}`
- **Queue Lag**: `ftei_queue_lag_events`, `ftei_queue_lag_seconds`
- **DLQ Depth**: `ftei_dlq_depth`
- **Latency**: `ftei_http_request_duration_seconds` (histogram for p50/p95/p99)

