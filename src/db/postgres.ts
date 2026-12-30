import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool, type PoolClient } from 'pg';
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
import { type EnqueueResult, type QueueStats, type StorageAdapter, hashApiKey } from './storage.js';

function mapTenantRow(row: Record<string, unknown>): Tenant {
  return {
    id: String(row.id),
    name: String(row.name),
    apiKeyHash: String(row.api_key_hash),
    isActive: Boolean(row.is_active),
    rateLimitCapacity: Number(row.rate_limit_capacity),
    rateLimitRefillPerSec: Number(row.rate_limit_refill_per_sec),
    createdAt: new Date(row.created_at as string),
  };
}

function mapQueueRow(row: Record<string, unknown>): QueuedEvent {
  return {
    id: String(row.id),
    tenantId: String(row.tenant_id),
    eventId: String(row.event_id),
    eventType: String(row.event_type),
    entityId: row.entity_id ? String(row.entity_id) : null,
    occurredAt: new Date(row.occurred_at as string),
    payload: (row.payload as Record<string, unknown>) ?? {},
    metadata: (row.metadata as Record<string, string>) ?? null,
    requestId: String(row.request_id),
    status: row.status as QueuedEvent['status'],
    attempts: Number(row.attempts),
    maxAttempts: Number(row.max_attempts),
    nextRunAt: new Date(row.next_run_at as string),
    lockedUntil: row.locked_until ? new Date(row.locked_until as string) : null,
    lockedBy: row.locked_by ? String(row.locked_by) : null,
    lastError: row.last_error ? String(row.last_error) : null,
    createdAt: new Date(row.created_at as string),
    updatedAt: new Date(row.updated_at as string),
  };
}

function mapDlqRow(row: Record<string, unknown>): DlqEvent {
  return {
    id: String(row.id),
    queueEventId: String(row.queue_event_id),
    tenantId: String(row.tenant_id),
    eventId: String(row.event_id),
    eventType: String(row.event_type),
    entityId: row.entity_id ? String(row.entity_id) : null,
    occurredAt: new Date(row.occurred_at as string),
    payload: (row.payload as Record<string, unknown>) ?? {},
    metadata: (row.metadata as Record<string, string>) ?? null,
    requestId: String(row.request_id),
    attempts: Number(row.attempts),
    errorMessage: String(row.error_message),
    status: row.status as DlqEvent['status'],
    redactedAt: row.redacted_at ? new Date(row.redacted_at as string) : null,
    patchedBy: row.patched_by ? String(row.patched_by) : null,
    patchNotes: row.patch_notes ? String(row.patch_notes) : null,
    replayedAt: row.replayed_at ? new Date(row.replayed_at as string) : null,
    createdAt: new Date(row.created_at as string),
    updatedAt: new Date(row.updated_at as string),
  };
}

export function applyDlqPatchToPayload(
  existingPayload: Record<string, unknown>,
  patch: DlqPatchInput,
): Record<string, unknown> {
  const nextPayload: Record<string, unknown> = structuredClone(existingPayload);
  if (patch.patchPayload) {
    for (const [k, v] of Object.entries(patch.patchPayload)) {
      nextPayload[k] = v;
    }
  }
  if (patch.redactFields && patch.redactFields.length > 0) {
    for (const fieldPath of patch.redactFields) {
      const parts = fieldPath.split('.');
      let current: Record<string, unknown> = nextPayload;
      for (let i = 0; i < parts.length - 1; i++) {
        const part = parts[i];
        if (current[part] && typeof current[part] === 'object' && !Array.isArray(current[part])) {
          current = current[part] as Record<string, unknown>;
        } else {
          current = {};
          break;
        }
      }
      const leaf = parts[parts.length - 1];
      if (leaf in current) {
        current[leaf] = '[REDACTED]';
      }
    }
  }
  return nextPayload;
}

export class PostgresStorageAdapter implements StorageAdapter {
  private readonly pool: Pool;

  constructor(databaseUrl: string) {
    this.pool = new Pool({
      connectionString: databaseUrl,
      max: 25,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 5000,
    });
  }

  async init(): Promise<void> {
    const dir = path.dirname(fileURLToPath(import.meta.url));
    const schemaPath = path.join(dir, 'schema.sql');
    const sql = await fs.readFile(schemaPath, 'utf8');
    await this.pool.query(sql);
  }

  async close(): Promise<void> {
    await this.pool.end();
  }

  async ping(): Promise<boolean> {
    try {
      await this.pool.query('SELECT 1');
      return true;
    } catch {
      return false;
    }
  }

  async upsertTenant(tenant: {
    id: string;
    name: string;
    apiKey: string;
    isActive?: boolean;
    rateLimitCapacity?: number;
    rateLimitRefillPerSec?: number;
  }): Promise<Tenant> {
    const apiKeyHash = hashApiKey(tenant.apiKey);
    const res = await this.pool.query(
      `INSERT INTO tenants (id, name, api_key_hash, is_active, rate_limit_capacity, rate_limit_refill_per_sec)
       VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (id) DO UPDATE SET
         name = EXCLUDED.name,
         api_key_hash = EXCLUDED.api_key_hash,
         is_active = EXCLUDED.is_active,
         rate_limit_capacity = EXCLUDED.rate_limit_capacity,
         rate_limit_refill_per_sec = EXCLUDED.rate_limit_refill_per_sec
       RETURNING *`,
      [
        tenant.id,
        tenant.name,
        apiKeyHash,
        tenant.isActive ?? true,
        tenant.rateLimitCapacity ?? 100,
        tenant.rateLimitRefillPerSec ?? 50,
      ],
    );
    return mapTenantRow(res.rows[0]);
  }

  async findTenantByApiKey(rawKey: string): Promise<Tenant | null> {
    const apiKeyHash = hashApiKey(rawKey);
    const res = await this.pool.query('SELECT * FROM tenants WHERE api_key_hash = $1 LIMIT 1', [apiKeyHash]);
    if (res.rowCount === 0) return null;
    return mapTenantRow(res.rows[0]);
  }

  async enqueueEvent(params: {
    tenantId: string;
    event: IngestEventPayload;
    requestId: string;
    maxAttempts: number;
  }): Promise<EnqueueResult> {
    const { tenantId, event, requestId, maxAttempts } = params;
    const res = await this.pool.query(
      `INSERT INTO event_queue (
         tenant_id, event_id, event_type, entity_id, occurred_at, payload, metadata, request_id, max_attempts
       ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
       ON CONFLICT (tenant_id, event_id) DO NOTHING
       RETURNING id`,
      [
        tenantId,
        event.event_id,
        event.event_type,
        event.entity_id ?? null,
        event.occurred_at,
        JSON.stringify(event.payload),
        event.metadata ? JSON.stringify(event.metadata) : null,
        requestId,
        maxAttempts,
      ],
    );

    if (res.rowCount === 0) {
      return { queued: false, duplicate: true, queueId: null };
    }
    return { queued: true, duplicate: false, queueId: String(res.rows[0].id) };
  }

  async claimBatch(workerId: string, batchSize: number, leaseSeconds: number): Promise<QueuedEvent[]> {
    return this.withTransaction(async (client) => {
      const res = await client.query(
        `WITH candidate AS (
           SELECT id
           FROM event_queue
           WHERE (
             (status = 'pending' AND next_run_at <= NOW())
             OR (status = 'processing' AND locked_until <= NOW())
           )
           ORDER BY next_run_at ASC, created_at ASC
           LIMIT $1
           FOR UPDATE SKIP LOCKED
         )
         UPDATE event_queue q
         SET status = 'processing',
             locked_by = $2,
             locked_until = NOW() + ($3 || ' seconds')::interval,
             updated_at = NOW()
         FROM candidate
         WHERE q.id = candidate.id
         RETURNING q.*`,
        [batchSize, workerId, leaseSeconds],
      );
      return res.rows.map(mapQueueRow);
    });
  }

  async completeEventIdempotently(queueEvent: QueuedEvent): Promise<{ inserted: boolean }> {
    return this.withTransaction(async (client) => {
      const insertRes = await client.query(
        `INSERT INTO processed_events (
           tenant_id, event_id, event_type, entity_id, occurred_at, payload, request_id
         ) VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (tenant_id, event_id) DO NOTHING
         RETURNING event_id`,
        [
          queueEvent.tenantId,
          queueEvent.eventId,
          queueEvent.eventType,
          queueEvent.entityId,
          queueEvent.occurredAt.toISOString(),
          JSON.stringify(queueEvent.payload),
          queueEvent.requestId,
        ],
      );

      const inserted = (insertRes.rowCount ?? 0) > 0;

      if (inserted && queueEvent.entityId) {
        await client.query(
          `INSERT INTO entity_aggregates (
             tenant_id, entity_id, last_event_id, last_event_type, event_count, state, updated_at
           ) VALUES ($1, $2, $3, $4, 1, $5, NOW())
           ON CONFLICT (tenant_id, entity_id) DO UPDATE SET
             last_event_id = EXCLUDED.last_event_id,
             last_event_type = EXCLUDED.last_event_type,
             event_count = entity_aggregates.event_count + 1,
             state = entity_aggregates.state || EXCLUDED.state,
             updated_at = NOW()
           WHERE entity_aggregates.last_event_id <> EXCLUDED.last_event_id`,
          [
            queueEvent.tenantId,
            queueEvent.entityId,
            queueEvent.eventId,
            queueEvent.eventType,
            JSON.stringify(queueEvent.payload),
          ],
        );
      }

      await client.query(
        `UPDATE event_queue
         SET status = 'completed',
             locked_until = NULL,
             locked_by = NULL,
             updated_at = NOW()
         WHERE id = $1`,
        [queueEvent.id],
      );

      return { inserted };
    });
  }

  async scheduleRetry(queueEventId: string, attempts: number, nextRunAt: Date, errorMessage: string): Promise<void> {
    await this.pool.query(
      `UPDATE event_queue
       SET status = 'pending',
           attempts = $2,
           next_run_at = $3,
           locked_until = NULL,
           locked_by = NULL,
           last_error = $4,
           updated_at = NOW()
       WHERE id = $1`,
      [queueEventId, attempts, nextRunAt.toISOString(), errorMessage.slice(0, 2000)],
    );
  }

  async moveToDlq(queueEvent: QueuedEvent, attempts: number, errorMessage: string): Promise<DlqEvent> {
    return this.withTransaction(async (client) => {
      await client.query(
        `UPDATE event_queue
         SET status = 'dead_lettered',
             attempts = $2,
             locked_until = NULL,
             locked_by = NULL,
             last_error = $3,
             updated_at = NOW()
         WHERE id = $1`,
        [queueEvent.id, attempts, errorMessage.slice(0, 2000)],
      );

      const dlqRes = await client.query(
        `INSERT INTO dlq_events (
           queue_event_id, tenant_id, event_id, event_type, entity_id, occurred_at,
           payload, metadata, request_id, attempts, error_message, status
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'pending')
         ON CONFLICT (queue_event_id) DO UPDATE SET
           attempts = EXCLUDED.attempts,
           error_message = EXCLUDED.error_message,
           status = 'pending',
           updated_at = NOW()
         RETURNING *`,
        [
          queueEvent.id,
          queueEvent.tenantId,
          queueEvent.eventId,
          queueEvent.eventType,
          queueEvent.entityId,
          queueEvent.occurredAt.toISOString(),
          JSON.stringify(queueEvent.payload),
          queueEvent.metadata ? JSON.stringify(queueEvent.metadata) : null,
          queueEvent.requestId,
          attempts,
          errorMessage.slice(0, 2000),
        ],
      );

      return mapDlqRow(dlqRes.rows[0]);
    });
  }

  async listDlq(filter: DlqFilter): Promise<DlqEvent[]> {
    const conditions: string[] = [];
    const values: unknown[] = [];

    if (filter.tenantId) {
      values.push(filter.tenantId);
      conditions.push(`tenant_id = $${values.length}`);
    }
    if (filter.status) {
      values.push(filter.status);
      conditions.push(`status = $${values.length}`);
    }
    if (filter.eventType) {
      values.push(filter.eventType);
      conditions.push(`event_type = $${values.length}`);
    }

    const where = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), 200);
    const offset = Math.max(filter.offset ?? 0, 0);
    values.push(limit, offset);

    const res = await this.pool.query(
      `SELECT * FROM dlq_events ${where} ORDER BY created_at DESC LIMIT $${values.length - 1} OFFSET $${values.length}`,
      values,
    );
    return res.rows.map(mapDlqRow);
  }

  async getDlqById(id: string): Promise<DlqEvent | null> {
    const res = await this.pool.query('SELECT * FROM dlq_events WHERE id = $1 LIMIT 1', [id]);
    if (res.rowCount === 0) return null;
    return mapDlqRow(res.rows[0]);
  }

  async patchDlqEvent(id: string, patch: DlqPatchInput): Promise<DlqEvent | null> {
    return this.withTransaction(async (client) => {
      const existingRes = await client.query('SELECT * FROM dlq_events WHERE id = $1 FOR UPDATE', [id]);
      if (existingRes.rowCount === 0) return null;

      const existing = mapDlqRow(existingRes.rows[0]);
      const nextPayload = applyDlqPatchToPayload(existing.payload, patch);
      const isRedacted = Boolean(patch.redactFields && patch.redactFields.length > 0);

      const updatedRes = await client.query(
        `UPDATE dlq_events
         SET payload = $2,
             redacted_at = CASE WHEN $3 THEN NOW() ELSE redacted_at END,
             patched_by = $4,
             patch_notes = COALESCE($5, patch_notes),
             updated_at = NOW()
         WHERE id = $1
         RETURNING *`,
        [id, JSON.stringify(nextPayload), isRedacted, patch.patchedBy, patch.patchNotes ?? null],
      );
      return mapDlqRow(updatedRes.rows[0]);
    });
  }

  async replayDlqBatch(ids: string[], maxBatchSize = 100): Promise<DlqReplayResult> {
    const boundedIds = ids.slice(0, maxBatchSize);
    if (boundedIds.length === 0) {
      return { requested: 0, replayed: 0, skipped: 0, replayedIds: [] };
    }

    return this.withTransaction(async (client) => {
      const dlqRows = await client.query(
        `SELECT * FROM dlq_events
         WHERE id = ANY($1::uuid[]) AND status = 'pending'
         FOR UPDATE SKIP LOCKED`,
        [boundedIds],
      );

      const replayedIds: string[] = [];
      for (const row of dlqRows.rows) {
        await client.query(
          `UPDATE event_queue
           SET payload = $2,
               status = 'pending',
               attempts = 0,
               next_run_at = NOW(),
               locked_until = NULL,
               locked_by = NULL,
               last_error = NULL,
               updated_at = NOW()
           WHERE id = $1`,
          [row.queue_event_id, JSON.stringify(row.payload)],
        );

        await client.query(
          `UPDATE dlq_events
           SET status = 'replayed',
               replayed_at = NOW(),
               updated_at = NOW()
           WHERE id = $1`,
          [row.id],
        );

        replayedIds.push(String(row.id));
      }

      return {
        requested: boundedIds.length,
        replayed: replayedIds.length,
        skipped: boundedIds.length - replayedIds.length,
        replayedIds,
      };
    });
  }

  async getQueueStats(): Promise<QueueStats> {
    const res = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM event_queue WHERE status IN ('pending', 'processing')) AS lag_events,
         (SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)::float
          FROM event_queue WHERE status IN ('pending', 'processing')) AS lag_seconds,
         (SELECT COUNT(*)::int FROM dlq_events WHERE status = 'pending') AS dlq_depth,
         (SELECT COUNT(*)::int FROM processed_events) AS completed_count`,
    );
    const row = res.rows[0];
    return {
      lagEvents: Number(row.lag_events),
      lagSeconds: Number(row.lag_seconds),
      dlqDepth: Number(row.dlq_depth),
      completedCount: Number(row.completed_count),
    };
  }

  async getProcessedEvent(tenantId: string, eventId: string): Promise<ProcessedEvent | null> {
    const res = await this.pool.query(
      'SELECT * FROM processed_events WHERE tenant_id = $1 AND event_id = $2 LIMIT 1',
      [tenantId, eventId],
    );
    if (res.rowCount === 0) return null;
    const row = res.rows[0];
    return {
      tenantId: String(row.tenant_id),
      eventId: String(row.event_id),
      eventType: String(row.event_type),
      entityId: row.entity_id ? String(row.entity_id) : null,
      occurredAt: new Date(row.occurred_at as string),
      payload: (row.payload as Record<string, unknown>) ?? {},
      requestId: String(row.request_id),
      processedAt: new Date(row.processed_at as string),
    };
  }

  private async withTransaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
}

