import crypto from 'node:crypto';
import type { AppConfig } from '../config.js';
import type { StorageAdapter } from '../db/storage.js';
import { ServiceMetrics } from '../metrics.js';
import type { QueuedEvent } from '../types.js';

export type EventHandler = (event: QueuedEvent) => Promise<void>;

export function computeBackoffMs(
  attempt: number,
  baseMs: number,
  maxMs: number,
  rng: () => number = Math.random,
): number {
  const safeAttempt = Math.max(1, attempt);
  const exponential = Math.min(maxMs, baseMs * 2 ** (safeAttempt - 1));
  const half = exponential * 0.5;
  return Math.max(1, Math.round(half + rng() * half));
}

export async function defaultEventHandler(event: QueuedEvent): Promise<void> {
  if (event.payload.force_fail === true) {
    throw new Error(`Forced failure for event ${event.eventId}`);
  }
  const failUntilAttempt = Number(event.payload.fail_until_attempt ?? 0);
  if (failUntilAttempt > 0 && event.attempts + 1 <= failUntilAttempt) {
    throw new Error(`Transient failure on attempt ${event.attempts + 1} for event ${event.eventId}`);
  }
}

export interface WorkerOptions {
  workerId?: string;
  config: AppConfig;
  storage: StorageAdapter;
  metrics?: ServiceMetrics;
  handler?: EventHandler;
  rng?: () => number;
}

export class EventWorker {
  public readonly workerId: string;
  private readonly config: AppConfig;
  private readonly storage: StorageAdapter;
  private readonly metrics?: ServiceMetrics;
  private readonly handler: EventHandler;
  private readonly rng: () => number;
  private running = false;
  private timer: NodeJS.Timeout | null = null;
  private inFlight: Promise<void> | null = null;

  constructor(opts: WorkerOptions) {
    this.workerId = opts.workerId ?? `worker-${crypto.randomUUID().slice(0, 8)}`;
    this.config = opts.config;
    this.storage = opts.storage;
    this.metrics = opts.metrics;
    this.handler = opts.handler ?? defaultEventHandler;
    this.rng = opts.rng ?? Math.random;
  }

  async processBatchOnce(): Promise<number> {
    const batch = await this.storage.claimBatch(
      this.workerId,
      this.config.WORKER_BATCH_SIZE,
      this.config.WORKER_LEASE_SECONDS,
    );
    if (batch.length === 0) return 0;

    for (const item of batch) {
      const startNs = process.hrtime.bigint();
      try {
        await this.handler(item);
        await this.storage.completeEventIdempotently(item);
        this.metrics?.eventsProcessedTotal.inc({
          tenant_id: item.tenantId,
          event_type: item.eventType,
        });
        const elapsedSec = Number(process.hrtime.bigint() - startNs) / 1e9;
        this.metrics?.eventProcessingDurationSeconds.observe(
          { event_type: item.eventType, outcome: 'success' },
          elapsedSec,
        );
      } catch (err) {
        const errorMessage = err instanceof Error ? err.message : String(err);
        const nextAttempt = item.attempts + 1;
        this.metrics?.eventsFailedTotal.inc({
          tenant_id: item.tenantId,
          event_type: item.eventType,
        });

        if (nextAttempt >= item.maxAttempts) {
          await this.storage.moveToDlq(item, nextAttempt, errorMessage);
          this.metrics?.eventsDlqTotal.inc({
            tenant_id: item.tenantId,
            event_type: item.eventType,
          });
        } else {
          const delayMs = computeBackoffMs(
            nextAttempt,
            this.config.WORKER_BACKOFF_BASE_MS,
            this.config.WORKER_BACKOFF_MAX_MS,
            this.rng,
          );
          const nextRunAt = new Date(Date.now() + delayMs);
          await this.storage.scheduleRetry(item.id, nextAttempt, nextRunAt, errorMessage);
        }

        const elapsedSec = Number(process.hrtime.bigint() - startNs) / 1e9;
        this.metrics?.eventProcessingDurationSeconds.observe(
          { event_type: item.eventType, outcome: 'failure' },
          elapsedSec,
        );
      }
    }

    return batch.length;
  }

  start(): void {
    if (this.running) return;
    this.running = true;

    const tick = async () => {
      if (!this.running) return;
      try {
        this.inFlight = this.processBatchOnce().then(() => undefined);
        await this.inFlight;
      } catch (err) {
        console.error(`[${this.workerId}] Poll error:`, err);
      } finally {
        this.inFlight = null;
        if (this.running) {
          this.timer = setTimeout(() => void tick(), this.config.WORKER_POLL_INTERVAL_MS);
        }
      }
    };

    void tick();
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.inFlight) {
      await this.inFlight;
    }
  }
}

