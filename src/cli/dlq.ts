import { parseArgs } from 'node:util';
import { loadConfig } from '../config.js';
import { PostgresStorageAdapter } from '../db/postgres.js';
import type { DlqStatus } from '../types.js';

function printUsage(): void {
  console.log(`FTEI DLQ Management CLI

Usage:
  npm run dlq -- list [--tenant <id>] [--status pending|replayed|discarded] [--limit 50]
  npm run dlq -- inspect <dlq-id>
  npm run dlq -- redact <dlq-id> --fields <f1,f2> --by <operator> [--notes "..."]
  npm run dlq -- patch <dlq-id> --payload '<json>' --by <operator> [--notes "..."]
  npm run dlq -- replay --ids <id1,id2,...> [--max-batch 50]
`);
}

async function main(): Promise<void> {
  const [command, ...rest] = process.argv.slice(2);
  if (!command || command === '--help' || command === '-h') {
    printUsage();
    return;
  }

  const config = loadConfig();
  const storage = new PostgresStorageAdapter(config.DATABASE_URL);

  try {
    if (command === 'list') {
      const { values } = parseArgs({
        args: rest,
        options: {
          tenant: { type: 'string' },
          status: { type: 'string' },
          'event-type': { type: 'string' },
          limit: { type: 'string', default: '50' },
        },
      });
      const items = await storage.listDlq({
        tenantId: values.tenant,
        status: values.status as DlqStatus | undefined,
        eventType: values['event-type'],
        limit: Number(values.limit),
      });
      console.log(JSON.stringify({ count: items.length, items }, null, 2));
      return;
    }

    if (command === 'inspect') {
      const id = rest[0];
      if (!id) throw new Error('Missing <dlq-id>');
      const item = await storage.getDlqById(id);
      if (!item) {
        console.error(`DLQ item ${id} not found`);
        process.exitCode = 1;
        return;
      }
      console.log(JSON.stringify(item, null, 2));
      return;
    }

    if (command === 'redact') {
      const id = rest[0];
      if (!id) throw new Error('Missing <dlq-id>');
      const { values } = parseArgs({
        args: rest.slice(1),
        options: {
          fields: { type: 'string' },
          by: { type: 'string' },
          notes: { type: 'string' },
        },
      });
      if (!values.fields || !values.by) {
        throw new Error('redact requires --fields <f1,f2> and --by <operator>');
      }
      const updated = await storage.patchDlqEvent(id, {
        redactFields: values.fields.split(',').map((s) => s.trim()).filter(Boolean),
        patchedBy: values.by,
        patchNotes: values.notes,
      });
      if (!updated) {
        console.error(`DLQ item ${id} not found`);
        process.exitCode = 1;
        return;
      }
      console.log(JSON.stringify(updated, null, 2));
      return;
    }

    if (command === 'patch') {
      const id = rest[0];
      if (!id) throw new Error('Missing <dlq-id>');
      const { values } = parseArgs({
        args: rest.slice(1),
        options: {
          payload: { type: 'string' },
          by: { type: 'string' },
          notes: { type: 'string' },
        },
      });
      if (!values.payload || !values.by) {
        throw new Error('patch requires --payload <json> and --by <operator>');
      }
      const parsedPayload = JSON.parse(values.payload) as Record<string, unknown>;
      const updated = await storage.patchDlqEvent(id, {
        patchPayload: parsedPayload,
        patchedBy: values.by,
        patchNotes: values.notes,
      });
      if (!updated) {
        console.error(`DLQ item ${id} not found`);
        process.exitCode = 1;
        return;
      }
      console.log(JSON.stringify(updated, null, 2));
      return;
    }

    if (command === 'replay') {
      const { values } = parseArgs({
        args: rest,
        options: {
          ids: { type: 'string' },
          'max-batch': { type: 'string', default: '100' },
        },
      });
      if (!values.ids) {
        throw new Error('replay requires --ids <id1,id2,...>');
      }
      const ids = values.ids.split(',').map((s) => s.trim()).filter(Boolean);
      const result = await storage.replayDlqBatch(ids, Number(values['max-batch']));
      console.log(JSON.stringify(result, null, 2));
      return;
    }

    printUsage();
    process.exitCode = 1;
  } finally {
    await storage.close();
  }
}

main().catch((err) => {
  console.error('CLI error:', err instanceof Error ? err.message : err);
  process.exit(1);
});

