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
import { applyDlqPatchToPayload } from './postgres.js';
import { type EnqueueResult, type QueueStats, type StorageAdapter, hashApiKey } from './storage.js';

export class InMemoryStorageAdapter implements StorageAdapter {
  private readonly tenants = new Map<string, Tenant>();
  private readonly queue = new Map<string, QueuedEvent>();
  private readonly queueUniqueIndex = new Map<string, string>(); // `${tenantId}:${eventId}` -> queueId
  private readonly processed = new Map<string, ProcessedEvent>(); // `${tenantId}:${eventId}`
  private readonly aggregates = new Map<
    string,
    { tenantId: string; entityId: string; lastEventId: string; eventCount: number; state: Record<string, unknown> }
  >();
  private readonly dlq = new Map<string, DlqEvent>();
  private readonly dlqByQueueId = new Map<string, string>();

  async init(): Promise<void> {
    // No-op for in-memory adapter
  }

  async close(): Promise<void> {
    // No-op for in-memory adapter
  }

  async ping(): Promise<boolean> {
    return true;
  }

  async upsertTenant(tenant: {
    id: string;
    name: string;
    apiKey: string;
    isActive?: boolean;
    rateLimitCapacity?: number;
    rateLimitRefillPerSec?: number;
  }): Promise<Tenant> {
    const record: Tenant = {
      id: tenant.id,
      name: tenant.name,
      apiKeyHash: hashApiKey(tenant.apiKey),
      isActive: tenant.isActive ?? true,
      rateLimitCapacity: tenant.rateLimitCapacity ?? 100,
      rateLimitRefillPerSec: tenant.rateLimitRefillPerSec ?? 50,
      createdAt: new Date(),
    };
    this.tenants.set(record.id, record);
    return record;
  }

  async findTenantByApiKey(rawKey: string): Promise<Tenant | null> {
    const hash = hashApiKey(rawKey);
    for (const tenant of this.tenants.values()) {
      if (tenant.apiKeyHash === hash) return tenant;
    }
    return null;
  }

  async enqueueEvent(params: {
    tenantId: string;
    event: IngestEventPayload;
    requestId: string;
    maxAttempts: number;
  }): Promise<EnqueueResult> {
    const uniqueKey = `${params.tenantId}:${params.event.event_id}`;
    if (this.queueUniqueIndex.has(uniqueKey)) {
      return { queued: false, duplicate: true, queueId: null };
    }

    const id = crypto.randomUUID();
    const now = new Date();
    const record: QueuedEvent = {
      id,
      tenantId: params.tenantId,
      eventId: params.event.event_id,
      eventType: params.event.event_type,
      entityId: params.event.entity_id ?? null,
      occurredAt: new Date(params.event.occurred_at),
      payload: structuredClone(params.event.payload),
      metadata: params.event.metadata ? { ...params.event.metadata } : null,
      requestId: params.requestId,
      status: 'pending',
      attempts: 0,
      maxAttempts: params.maxAttempts,
      nextRunAt: now,
      lockedUntil: null,
      lockedBy: null,
      lastError: null,
      createdAt: now,
      updatedAt: now,
    };

    this.queue.set(id, record);
    this.queueUniqueIndex.set(uniqueKey, id);
    return { queued: true, duplicate: false, queueId: id };
  }

  async claimBatch(workerId: string, batchSize: number, leaseSeconds: number): Promise<QueuedEvent[]> {
    const now = new Date();
    const leaseUntil = new Date(now.getTime() + leaseSeconds * 1000);
    const candidates: QueuedEvent[] = [];

    for (const item of this.queue.values()) {
      const isPendingReady = item.status === 'pending' && item.nextRunAt.getTime() <= now.getTime();
      const isExpiredLease =
        item.status === 'processing' && item.lockedUntil !== null && item.lockedUntil.getTime() <= now.getTime();
      if (isPendingReady || isExpiredLease) {
        candidates.push(item);
      }
    }

    candidates.sort((a, b) => a.nextRunAt.getTime() - b.nextRunAt.getTime() || a.createdAt.getTime() - b.createdAt.getTime());

    const claimed: QueuedEvent[] = [];
    for (const item of candidates.slice(0, batchSize)) {
      item.status = 'processing';
      item.lockedBy = workerId;
      item.lockedUntil = leaseUntil;
      item.updatedAt = now;
      claimed.push(structuredClone(item));
    }
    return claimed;
  }

  async completeEventIdempotently(queueEvent: QueuedEvent): Promise<{ inserted: boolean }> {
    const key = `${queueEvent.tenantId}:${queueEvent.eventId}`;
    let inserted = false;

    if (!this.processed.has(key)) {
      inserted = true;
      this.processed.set(key, {
        tenantId: queueEvent.tenantId,
        eventId: queueEvent.eventId,
        eventType: queueEvent.eventType,
        entityId: queueEvent.entityId,
        occurredAt: queueEvent.occurredAt,
        payload: structuredClone(queueEvent.payload),
        requestId: queueEvent.requestId,
        processedAt: new Date(),
      });

      if (queueEvent.entityId) {
        const aggKey = `${queueEvent.tenantId}:${queueEvent.entityId}`;
        const existing = this.aggregates.get(aggKey);
        if (!existing) {
          this.aggregates.set(aggKey, {
            tenantId: queueEvent.tenantId,
            entityId: queueEvent.entityId,
            lastEventId: queueEvent.eventId,
            eventCount: 1,
            state: structuredClone(queueEvent.payload),
          });
        } else if (existing.lastEventId !== queueEvent.eventId) {
          existing.lastEventId = queueEvent.eventId;
          existing.eventCount += 1;
          existing.state = { ...existing.state, ...structuredClone(queueEvent.payload) };
        }
      }
    }

    const q = this.queue.get(queueEvent.id);
    if (q) {
      q.status = 'completed';
      q.lockedUntil = null;
      q.lockedBy = null;
      q.updatedAt = new Date();
    }

    return { inserted };
  }

  async scheduleRetry(queueEventId: string, attempts: number, nextRunAt: Date, errorMessage: string): Promise<void> {
    const q = this.queue.get(queueEventId);
    if (!q) return;
    q.status = 'pending';
    q.attempts = attempts;
    q.nextRunAt = nextRunAt;
    q.lockedUntil = null;
    q.lockedBy = null;
    q.lastError = errorMessage.slice(0, 2000);
    q.updatedAt = new Date();
  }

  async moveToDlq(queueEvent: QueuedEvent, attempts: number, errorMessage: string): Promise<DlqEvent> {
    const now = new Date();
    const q = this.queue.get(queueEvent.id);
    if (q) {
      q.status = 'dead_lettered';
      q.attempts = attempts;
      q.lockedUntil = null;
      q.lockedBy = null;
      q.lastError = errorMessage.slice(0, 2000);
      q.updatedAt = now;
    }

    const existingDlqId = this.dlqByQueueId.get(queueEvent.id);
    if (existingDlqId) {
      const existing = this.dlq.get(existingDlqId)!;
      existing.attempts = attempts;
      existing.errorMessage = errorMessage.slice(0, 2000);
      existing.status = 'pending';
      existing.updatedAt = now;
      return structuredClone(existing);
    }

    const dlqRecord: DlqEvent = {
      id: crypto.randomUUID(),
      queueEventId: queueEvent.id,
      tenantId: queueEvent.tenantId,
      eventId: queueEvent.eventId,
      eventType: queueEvent.eventType,
      entityId: queueEvent.entityId,
      occurredAt: queueEvent.occurredAt,
      payload: structuredClone(queueEvent.payload),
      metadata: queueEvent.metadata ? { ...queueEvent.metadata } : null,
      requestId: queueEvent.requestId,
      attempts,
      errorMessage: errorMessage.slice(0, 2000),
      status: 'pending',
      redactedAt: null,
      patchedBy: null,
      patchNotes: null,
      replayedAt: null,
      createdAt: now,
      updatedAt: now,
    };
    this.dlq.set(dlqRecord.id, dlqRecord);
    this.dlqByQueueId.set(queueEvent.id, dlqRecord.id);
    return structuredClone(dlqRecord);
  }

  async listDlq(filter: DlqFilter): Promise<DlqEvent[]> {
    let items = Array.from(this.dlq.values());
    if (filter.tenantId) items = items.filter((d) => d.tenantId === filter.tenantId);
    if (filter.status) items = items.filter((d) => d.status === filter.status);
    if (filter.eventType) items = items.filter((d) => d.eventType === filter.eventType);
    items.sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
    const offset = Math.max(filter.offset ?? 0, 0);
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), 200);
    return items.slice(offset, offset + limit).map((d) => structuredClone(d));
  }

  async getDlqById(id: string): Promise<DlqEvent | null> {
    const item = this.dlq.get(id);
    return item ? structuredClone(item) : null;
  }

  async patchDlqEvent(id: string, patch: DlqPatchInput): Promise<DlqEvent | null> {
    const item = this.dlq.get(id);
    if (!item) return null;
    item.payload = applyDlqPatchToPayload(item.payload, patch);
    if (patch.redactFields && patch.redactFields.length > 0) {
      item.redactedAt = new Date();
    }
    item.patchedBy = patch.patchedBy;
    if (patch.patchNotes !== undefined) item.patchNotes = patch.patchNotes;
    item.updatedAt = new Date();
    return structuredClone(item);
  }

  async replayDlqBatch(ids: string[], maxBatchSize = 100): Promise<DlqReplayResult> {
    const bounded = ids.slice(0, maxBatchSize);
    const replayedIds: string[] = [];
    const now = new Date();

    for (const id of bounded) {
      const dlqItem = this.dlq.get(id);
      if (!dlqItem || dlqItem.status !== 'pending') continue;
      const q = this.queue.get(dlqItem.queueEventId);
      if (q) {
        q.payload = structuredClone(dlqItem.payload);
        q.status = 'pending';
        q.attempts = 0;
        q.nextRunAt = now;
        q.lockedUntil = null;
        q.lockedBy = null;
        q.lastError = null;
        q.updatedAt = now;
      }
      dlqItem.status = 'replayed';
      dlqItem.replayedAt = now;
      dlqItem.updatedAt = now;
      replayedIds.push(dlqItem.id);
    }

    return {
      requested: bounded.length,
      replayed: replayedIds.length,
      skipped: bounded.length - replayedIds.length,
      replayedIds,
    };
  }

  async getQueueStats(): Promise<QueueStats> {
    const now = Date.now();
    let lagEvents = 0;
    let oldestCreated = now;
    for (const q of this.queue.values()) {
      if (q.status === 'pending' || q.status === 'processing') {
        lagEvents++;
        if (q.createdAt.getTime() < oldestCreated) {
          oldestCreated = q.createdAt.getTime();
        }
      }
    }
    const lagSeconds = lagEvents > 0 ? Math.max(0, (now - oldestCreated) / 1000) : 0;
    let dlqDepth = 0;
    for (const d of this.dlq.values()) {
      if (d.status === 'pending') dlqDepth++;
    }
    return {
      lagEvents,
      lagSeconds,
      dlqDepth,
      completedCount: this.processed.size,
    };
  }

  async getProcessedEvent(tenantId: string, eventId: string): Promise<ProcessedEvent | null> {
    return this.processed.get(`${tenantId}:${eventId}`) ?? null;
  }

  getEntityAggregate(tenantId: string, entityId: string) {
    return this.aggregates.get(`${tenantId}:${entityId}`) ?? null;
  }
}

