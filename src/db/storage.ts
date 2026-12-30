import crypto from 'node:crypto';
import type {
  DlqEvent,
  DlqFilter,
  DlqPatchInput,
  DlqReplayResult,
  IngestEventPayload,
  ProcessedEvent,
  QueuedEvent,
  Tenant,
} from '../types.js';

export function hashApiKey(rawKey: string): string {
  return crypto.createHash('sha256').update(rawKey).digest('hex');
}

export interface EnqueueResult {
  queued: boolean;
  duplicate: boolean;
  queueId: string | null;
}

export interface QueueStats {
  lagEvents: number;
  lagSeconds: number;
  dlqDepth: number;
  completedCount: number;
}

export interface StorageAdapter {
  init(): Promise<void>;
  close(): Promise<void>;
  ping(): Promise<boolean>;

  // Tenant auth
  upsertTenant(tenant: {
    id: string;
    name: string;
    apiKey: string;
    isActive?: boolean;
    rateLimitCapacity?: number;
    rateLimitRefillPerSec?: number;
  }): Promise<Tenant>;
  findTenantByApiKey(rawKey: string): Promise<Tenant | null>;

  // Ingestion
  enqueueEvent(params: {
    tenantId: string;
    event: IngestEventPayload;
    requestId: string;
    maxAttempts: number;
  }): Promise<EnqueueResult>;

  // Worker polling & exactly-once processing
  claimBatch(workerId: string, batchSize: number, leaseSeconds: number): Promise<QueuedEvent[]>;
  completeEventIdempotently(queueEvent: QueuedEvent): Promise<{ inserted: boolean }>;
  scheduleRetry(queueEventId: string, attempts: number, nextRunAt: Date, errorMessage: string): Promise<void>;
  moveToDlq(queueEvent: QueuedEvent, attempts: number, errorMessage: string): Promise<DlqEvent>;

  // DLQ inspection, redaction/patching, and safe replay
  listDlq(filter: DlqFilter): Promise<DlqEvent[]>;
  getDlqById(id: string): Promise<DlqEvent | null>;
  patchDlqEvent(id: string, patch: DlqPatchInput): Promise<DlqEvent | null>;
  replayDlqBatch(ids: string[], maxBatchSize?: number): Promise<DlqReplayResult>;

  // Observability / queries
  getQueueStats(): Promise<QueueStats>;
  getProcessedEvent(tenantId: string, eventId: string): Promise<ProcessedEvent | null>;
}

