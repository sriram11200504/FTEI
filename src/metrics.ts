import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

export class ServiceMetrics {
  public readonly registry: Registry;

  public readonly httpRequestDurationSeconds: Histogram<string>;
  public readonly eventProcessingDurationSeconds: Histogram<string>;
  public readonly eventsIngestedTotal: Counter<string>;
  public readonly eventsDeduplicatedTotal: Counter<string>;
  public readonly eventsProcessedTotal: Counter<string>;
  public readonly eventsFailedTotal: Counter<string>;
  public readonly eventsDlqTotal: Counter<string>;
  public readonly dlqReplayedTotal: Counter<string>;
  public readonly rateLimitRejectedTotal: Counter<string>;
  public readonly redisDegradedTotal: Counter<string>;

  public readonly queueLagEvents: Gauge<string>;
  public readonly queueLagSeconds: Gauge<string>;
  public readonly dlqDepth: Gauge<string>;

  constructor(registerDefault = true) {
    this.registry = new Registry();
    if (registerDefault) {
      collectDefaultMetrics({ register: this.registry, prefix: 'ftei_nodejs_' });
    }

    this.httpRequestDurationSeconds = new Histogram({
      name: 'ftei_http_request_duration_seconds',
      help: 'HTTP request latency in seconds',
      labelNames: ['method', 'route', 'status_code'],
      buckets: [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
      registers: [this.registry],
    });

    this.eventProcessingDurationSeconds = new Histogram({
      name: 'ftei_event_processing_duration_seconds',
      help: 'Async consumer event processing duration in seconds',
      labelNames: ['event_type', 'outcome'],
      buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5],
      registers: [this.registry],
    });

    this.eventsIngestedTotal = new Counter({
      name: 'ftei_events_ingested_total',
      help: 'Total events accepted for async processing',
      labelNames: ['tenant_id', 'event_type'],
      registers: [this.registry],
    });

    this.eventsDeduplicatedTotal = new Counter({
      name: 'ftei_events_deduplicated_total',
      help: 'Total duplicate events caught by Redis lease or DB unique constraint',
      labelNames: ['tenant_id', 'layer'],
      registers: [this.registry],
    });

    this.eventsProcessedTotal = new Counter({
      name: 'ftei_events_processed_total',
      help: 'Total events processed with exactly-once effect',
      labelNames: ['tenant_id', 'event_type'],
      registers: [this.registry],
    });

    this.eventsFailedTotal = new Counter({
      name: 'ftei_events_failed_total',
      help: 'Total consumer processing failures (retried or dead-lettered)',
      labelNames: ['tenant_id', 'event_type'],
      registers: [this.registry],
    });

    this.eventsDlqTotal = new Counter({
      name: 'ftei_events_dlq_total',
      help: 'Total events routed to the Dead-Letter Queue',
      labelNames: ['tenant_id', 'event_type'],
      registers: [this.registry],
    });

    this.dlqReplayedTotal = new Counter({
      name: 'ftei_dlq_replayed_total',
      help: 'Total DLQ events replayed back into the ingestion queue',
      labelNames: ['tenant_id'],
      registers: [this.registry],
    });

    this.rateLimitRejectedTotal = new Counter({
      name: 'ftei_rate_limit_rejected_total',
      help: 'Total requests rejected by per-tenant token bucket rate limiter',
      labelNames: ['tenant_id'],
      registers: [this.registry],
    });

    this.redisDegradedTotal = new Counter({
      name: 'ftei_redis_degraded_total',
      help: 'Total requests handled under Redis-unavailable degraded mode',
      labelNames: ['route', 'policy', 'action'],
      registers: [this.registry],
    });

    this.queueLagEvents = new Gauge({
      name: 'ftei_queue_lag_events',
      help: 'Number of pending or in-flight events waiting in the queue',
      registers: [this.registry],
    });

    this.queueLagSeconds = new Gauge({
      name: 'ftei_queue_lag_seconds',
      help: 'Age in seconds of the oldest pending event in the queue',
      registers: [this.registry],
    });

    this.dlqDepth = new Gauge({
      name: 'ftei_dlq_depth',
      help: 'Number of pending events currently in the Dead-Letter Queue',
      registers: [this.registry],
    });
  }
}

