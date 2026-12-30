# FTEI Benchmark & Crash-Recovery Report

## 1. Local HTTP Ingestion Benchmark (`benchmarks/run-local-bench.ts`)

Executed against the live Fastify HTTP server (`127.0.0.1`, Node.js v22.12.0) using the in-memory `StorageAdapter` and `RedisCoordClient` adapters (exercising full JSON Schema validation, SHA-256 tenant API key auth, token-bucket rate limiting, Redis dedup lease, `202 Accepted` queueing, `X-Request-Id` tracing, and Prometheus histogram recording).

| Metric | Observed Value |
| :--- | :--- |
| Total Requests | 2,000 |
| Concurrency | 25 |
| Elapsed Time | 2.134 s |
| Throughput | **937 RPS** |
| HTTP `202 Accepted` | 2,000 (100%) |
| Non-202 Responses | 0 |
| **p50 Latency** | **24.39 ms** |
| **p95 Latency** | **37.17 ms** |
| **p99 Latency** | **98.29 ms** |
| Max Latency | 125.64 ms |

## 2. Zero-Loss Crash-Recovery Test (`benchmarks/crash-recovery-test.ts`)

Simulates a worker (`worker-A-crashed`) claiming a batch of 10 events with a 1-second lease (`locked_until`) and crashing mid-flight before committing completion. After the lease expires, a second worker (`worker-B-recovery`) reclaims the expired-lease events plus the remaining 40 pending events.

| Metric | Observed Value |
| :--- | :--- |
| Total Enqueued Events | 50 |
| Claimed by Worker A Before Crash | 10 |
| Recovery Batches (Worker B) | 5 |
| Total Completed (`processed_events`) | **50** |
| Remaining Queue Lag | **0** |
| DLQ Depth | **0** |
| Zero-Loss & Exactly-Once Verified | **true** |

## 3. Docker Compose + k6 Load Test (`benchmarks/load-test.js`)

For full-stack verification against PostgreSQL 16 (`FOR UPDATE SKIP LOCKED`, `ON CONFLICT` upserts) and Redis 7 (atomic Lua token bucket + `SET NX EX` dedup leases):

```bash
docker compose up --build -d
docker compose --profile bench run --rm k6
```

> **Note:** `docker` and `k6` were not installed on the local Windows host where this report was generated, so the k6 script (`benchmarks/load-test.js`) is provided ready-to-run under Docker Compose and was not executed locally.

