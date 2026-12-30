export interface Tenant {
  id: string;
  name: string;
  apiKeyHash: string;
  isActive: boolean;
  rateLimitCapacity: number;
  rateLimitRefillPerSec: number;
  createdAt: Date;
}

export interface IngestEventPayload {
  event_id: string;
  event_type: string;
  occurred_at: string;
  entity_id?: string;
  payload: Record<string, unknown>;
  metadata?: Record<string, string>;
}

export type QueueStatus = 'pending' | 'processing' | 'completed' | 'dead_lettered';

export interface QueuedEvent {
  id: string;
  tenantId: string;
  eventId: string;
  eventType: string;
  entityId: string | null;
  occurredAt: Date;
  payload: Record<string, unknown>;
  metadata: Record<string, string> | null;
  requestId: string;
  status: QueueStatus;
  attempts: number;
  maxAttempts: number;
  nextRunAt: Date;
  lockedUntil: Date | null;
  lockedBy: string | null;
  lastError: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface ProcessedEvent {
  tenantId: string;
  eventId: string;
  eventType: string;
  entityId: string | null;
  occurredAt: Date;
  payload: Record<string, unknown>;
  requestId: string;
  processedAt: Date;
}

export type DlqStatus = 'pending' | 'replayed' | 'discarded';

export interface DlqEvent {
  id: string;
  queueEventId: string;
  tenantId: string;
  eventId: string;
  eventType: string;
  entityId: string | null;
  occurredAt: Date;
  payload: Record<string, unknown>;
  metadata: Record<string, string> | null;
  requestId: string;
  attempts: number;
  errorMessage: string;
  status: DlqStatus;
  redactedAt: Date | null;
  patchedBy: string | null;
  patchNotes: string | null;
  replayedAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  limit: number;
  resetAfterSeconds: number;
  degraded: boolean;
}

export interface DedupLeaseResult {
  acquired: boolean;
  degraded: boolean;
}

export interface DlqFilter {
  tenantId?: string;
  status?: DlqStatus;
  eventType?: string;
  limit?: number;
  offset?: number;
}

export interface DlqPatchInput {
  redactFields?: string[];
  patchPayload?: Record<string, unknown>;
  patchedBy: string;
  patchNotes?: string;
}

export interface DlqReplayResult {
  requested: number;
  replayed: number;
  skipped: number;
  replayedIds: string[];
}

