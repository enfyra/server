import { createHash, randomUUID } from 'node:crypto';
import { logStore } from './log-store';
import type { PendingRuntimeLog, RuntimeLogMetadata, RuntimeLogRecord, RuntimeLogTable } from './types/runtime-log.types';

const MAX_RECORD_BYTES = 65_536;
const MAX_QUEUE_BYTES = 8 * 1024 * 1024;
const pending = new Map<string, PendingRuntimeLog>();
const capturedUserLogs = new WeakSet<unknown[]>();
let queuedBytes = 0;
let dropped = 0;
let instanceId: string | null = null;
let consoleCaptureInstalled = false;
let flushCallback: (() => Promise<void>) | undefined;
const sensitive =
  /authorization|cookie|password|secret|token|credential|api[-_]?key|x[-_]?enfyra[-_]?pat|\bpat\b/i;

export function sanitizeRuntimeLog(value: unknown): unknown {
  const seen = new WeakSet<object>();
  let nodes = 0;
  let characters = 16_000;
  const visit = (item: unknown, depth: number): unknown => {
    if (++nodes > 2000 || depth > 8) return '[Truncated]';
    if (typeof item === 'string') {
      const text = item.slice(0, Math.max(0, Math.min(4096, characters)));
      characters -= text.length;
      return text
        .replace(/(Bearer\s+)[^\s"']+/gi, '$1[REDACTED]')
        .replace(/\b(efy_pat_)[A-Za-z0-9._~+/=-]+/gi, '$1[REDACTED]')
        .replace(/\b([A-Za-z0-9_-]{20,})\.([A-Za-z0-9_-]{20,})\.([A-Za-z0-9_-]{20,})\b/g, '[REDACTED]')
        .replace(/((?:password|secret|token|api[_-]?key|x[-_]?enfyra[-_]?pat)\s*[=:]\s*)[^\s&,;]+/gi, '$1[REDACTED]')
        .replace(/(\w+:\/\/)[^\s/@]*:[^\s/@]+@/g, '$1[REDACTED]@');
    }
    if (item === null || typeof item === 'number' || typeof item === 'boolean') return item;
    if (typeof item === 'bigint') return String(item);
    if (typeof item !== 'object') return String(item);
    if (seen.has(item)) return '[Circular]';
    seen.add(item);
    if (item instanceof Error) return visit({ name: item.name, message: item.message, stack: item.stack, code: 'code' in item ? item.code : undefined }, depth + 1);
    if (item instanceof Date) return item.toISOString();
    if (Array.isArray(item)) return item.slice(0, 200).map((entry: unknown) => visit(entry, depth + 1));
    return Object.fromEntries(Object.entries(item).slice(0, 100).map(([key, entry]: [string, unknown]) => [key, sensitive.test(key) ? '[REDACTED]' : visit(entry, depth + 1)]));
  };
  try { return visit(value, 0); } catch { return '[Unserializable]'; }
}

function measureRecordBytes(
  record: RuntimeLogRecord,
  serializedFields?: PendingRuntimeLog['serializedFields'],
): number {
  if (!serializedFields) {
    return Buffer.byteLength(JSON.stringify(record));
  }
  const hasDetails = serializedFields.details !== undefined;
  const hasEntries = serializedFields.entries !== undefined;
  if (!hasDetails && !hasEntries) {
    return Buffer.byteLength(JSON.stringify(record));
  }
  const shell = {
    ...record,
    ...(hasDetails ? { details: null } : {}),
    ...(hasEntries ? { entries: null } : {}),
  };
  let bytes = Buffer.byteLength(JSON.stringify(shell));
  if (hasDetails) {
    bytes += Buffer.byteLength(serializedFields.details!) - 4;
  }
  if (hasEntries) {
    bytes += Buffer.byteLength(serializedFields.entries!) - 4;
  }
  return bytes;
}

function enqueue(
  table: RuntimeLogTable,
  record: RuntimeLogRecord,
  serializedFields?: PendingRuntimeLog['serializedFields'],
): void {
  const bytes = measureRecordBytes(record, serializedFields);
  if (
    bytes > MAX_RECORD_BYTES ||
    pending.size >= 2000 ||
    queuedBytes + bytes > MAX_QUEUE_BYTES
  ) {
    dropped++;
    if (dropped === 1 || dropped % 100 === 0)
      process.stderr.write('[RuntimeLog] Memory buffer full; log records dropped\n');
    return;
  }
  pending.set(record.eventId, {
    table,
    record,
    bytes,
    ...(serializedFields !== undefined ? { serializedFields } : {}),
  });
  queuedBytes += bytes;
}

function baseRecord(component: string, metadata: RuntimeLogMetadata = {}): RuntimeLogRecord {
  return {
    eventId: randomUUID(), occurredAt: new Date().toISOString(),
    correlationId: metadata.correlationId == null ? logStore.getStore()?.correlationId ?? null : String(metadata.correlationId).slice(0, 255),
    instanceId, component: component.slice(0, 255),
    sourceKind: metadata.sourceKind == null ? null : String(metadata.sourceKind).slice(0, 255), sourceId: metadata.sourceId == null ? null : String(metadata.sourceId).slice(0, 255),
    statusCode: typeof metadata.statusCode === 'number' && Number.isInteger(metadata.statusCode) ? metadata.statusCode : null,
  };
}

export function recordSystemError(message: string, metadata: RuntimeLogMetadata = {}): void {
  const safe = sanitizeRuntimeLog(metadata);
  const safeMessage = String(sanitizeRuntimeLog(message));
  const event = metadata.data && typeof metadata.data === 'object' && 'event' in metadata.data ? metadata.data.event : undefined;
  const code = String(metadata.code ?? metadata.errorCode ?? event ?? 'SYSTEM_ERROR').slice(0, 255);
  const component = String(metadata.context ?? metadata.component ?? 'System');
  const detailsJson = JSON.stringify(safe);
  let detailsValue: unknown = safe;
  let serializedDetails = detailsJson;
  if (Buffer.byteLength(detailsJson) > 24_000) {
    detailsValue = {
      truncated: true,
      preview: Buffer.from(detailsJson).subarray(0, 20_000).toString('utf8'),
    };
    serializedDetails = JSON.stringify(detailsValue);
  }
  enqueue(
    'enfyra_system_error',
    {
      ...baseRecord(component, metadata),
      code,
      message: safeMessage,
      severity: metadata.fatal ? 'fatal' : 'error',
      fingerprint: createHash('sha256').update(component + ':' + code + ':' + safeMessage).digest('hex'),
      stack: safe && typeof safe === 'object' && 'stack' in safe && typeof safe.stack === 'string' ? safe.stack : null,
      details: detailsValue,
    },
    { details: serializedDetails },
  );
}

export function recordUserLog(entries: unknown[], metadata: RuntimeLogMetadata = {}): void {
  if (!entries.length || capturedUserLogs.has(entries)) return;
  capturedUserLogs.add(entries);
  const selected: unknown[] = [];
  const serializedEntries: string[] = [];
  let bytes = 0;
  for (const entry of entries.slice(0, 200)) {
    const safe = sanitizeRuntimeLog(entry);
    const entryJson = JSON.stringify(safe);
    const size = Buffer.byteLength(entryJson);
    if (bytes + size > 40_000) break;
    selected.push(safe);
    serializedEntries.push(entryJson);
    bytes += size;
  }
  enqueue(
    'enfyra_user_log',
    {
      ...baseRecord(String(metadata.component ?? 'Script'), metadata),
      entries: selected,
      entryCount: entries.length,
      truncated: selected.length < entries.length || metadata.truncated === true,
    },
    { entries: `[${serializedEntries.join(',')}]` },
  );
}

export function peekRuntimeLogs(limit = 50): PendingRuntimeLog[] {
  const result: PendingRuntimeLog[] = [];
  for (const item of pending.values()) {
    if (result.length >= limit) break;
    result.push(item);
  }
  return result;
}

export function acknowledgeRuntimeLog(eventId: string): void {
  const acknowledged = pending.get(eventId);
  if (!acknowledged) return;
  pending.delete(eventId);
  queuedBytes -= acknowledged.bytes;
}

export function acknowledgeRuntimeLogs(eventIds: readonly string[]): void {
  for (const eventId of eventIds) {
    acknowledgeRuntimeLog(eventId);
  }
}

export function setRuntimeLogInstance(value: string): void { instanceId = value; }
export function getRuntimeLogBufferStats() { return { pending: pending.size, bytes: queuedBytes, dropped }; }
export function setRuntimeLogFlush(callback: (() => Promise<void>) | undefined): void { flushCallback = callback; }
export async function flushRuntimeLogsBeforeExit(): Promise<void> {
  if (!flushCallback) return;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([flushCallback(), new Promise<void>((resolve) => { timer = setTimeout(resolve, 1500); })]);
  } finally { clearTimeout(timer); }
}

export function installConsoleErrorCapture(): void {
  if (consoleCaptureInstalled) return;
  consoleCaptureInstalled = true;
  const original = console.error.bind(console);
  console.error = (...args: unknown[]) => {
    recordSystemError(typeof args[0] === 'string' ? args[0] : 'Console error', { context: 'Console', arguments: args });
    original(...args.map(sanitizeRuntimeLog));
  };
}
