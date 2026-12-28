import { createHash } from 'node:crypto';
import { closeSync, constants, openSync } from 'node:fs';
import { resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import {
  integer,
  countItems,
  PayloadTooLarge,
  validRejectionCount,
  type Sink,
} from './pipeline.js';
import {
  decodeBatch,
  encodeBatch,
  signals,
  type Signal,
  type Batch,
  type ExportResult,
} from './protocol.js';
import { DeliveryError } from './sinks.js';

export interface QueueOptions {
  /** A dedicated local SQLite file. One collector may use it at a time. */
  path: string;
  /** A stable identifier for the destination. Only its digest is stored. */
  destination: string;
  /** Maximum retained batches, including in-flight and failed batches. */
  capacity?: number;
  /** Combined size of serialized Protobuf payloads. */
  maxBytes?: number;
  /** Initial retry delay in milliseconds, before jitter and server guidance. */
  retryDelayMs?: number;
  /** Requeue permanently failed batches when starting the collector. */
  retryFailed?: boolean;
  onPartialSuccess?: (signal: Signal, result: ExportResult) => void;
}

export interface QueueStats {
  size: number;
  capacity: number;
  bytes: number;
  maxBytes: number;
  failed: number;
  retries: number;
  delivered: number;
  rejected: number;
  enqueueFailures: number;
}

const applicationId = 0x4f544c51;
function database(path: string, destination: string) {
  if (!path?.trim() || path === ':memory:') throw new Error('Expected a queue file path');
  if (!destination?.trim()) throw new Error('Expected a queue destination identifier');
  const file = resolve(path);
  // Create the file with private permissions before SQLite creates its journal.
  closeSync(openSync(file, constants.O_RDWR | constants.O_CREAT | constants.O_NOFOLLOW, 0o600));
  const db = new DatabaseSync(file);
  try {
    db.exec('PRAGMA locking_mode=EXCLUSIVE');
    const id = db.prepare('PRAGMA application_id').get()!.application_id;
    const version = db.prepare('PRAGMA user_version').get()!.user_version;
    const empty =
      id === 0 && version === 0 && !db.prepare('SELECT 1 FROM sqlite_schema LIMIT 1').get();
    if (!empty && (id !== applicationId || version !== 1))
      throw new Error('Expected an OpenTelemetry queue database version 1');
    db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN EXCLUSIVE');
    if (empty)
      db.exec(`
      CREATE TABLE destination (digest TEXT PRIMARY KEY) STRICT;
      CREATE TABLE batches (
        id INTEGER PRIMARY KEY,
        signal TEXT NOT NULL,
        payload BLOB NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        due INTEGER NOT NULL DEFAULT 0,
        failed INTEGER NOT NULL DEFAULT 0
      ) STRICT;
      CREATE INDEX by_signal ON batches(signal,failed,id);
      PRAGMA application_id=${applicationId};
      PRAGMA user_version=1;
    `);
    const digest = createHash('sha256').update(destination).digest('hex');
    if (db.prepare('SELECT 1 FROM batches LIMIT 1').get()) {
      if (db.prepare('SELECT digest FROM destination').get()?.digest !== digest)
        throw new Error('Queue has retained data for a different destination');
    } else {
      db.exec('DELETE FROM destination');
      db.prepare('INSERT INTO destination VALUES (?)').run(digest);
    }
    db.exec('COMMIT');
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

export function openQueue(options: QueueOptions, sink: Sink, onError?: (error: unknown) => void) {
  const capacity = integer('queue.capacity', options.capacity ?? 1000);
  const maxBytes = integer(
    'queue.maxBytes',
    options.maxBytes ?? 256 * 1024 * 1024,
    1,
    Number.MAX_SAFE_INTEGER,
  );
  const retryDelay = integer('queue.retryDelayMs', options.retryDelayMs ?? 1000, 1, 60000);
  const db = database(options.path, options.destination);
  try {
    const initial = db
      .prepare(
        'SELECT COUNT(*) AS size, COALESCE(SUM(length(payload)),0) AS bytes, COALESCE(SUM(failed),0) AS failed FROM batches',
      )
      .get()!;
    const stats: QueueStats = {
      size: Number(initial.size),
      bytes: Number(initial.bytes),
      failed: Number(initial.failed),
      capacity,
      maxBytes,
      retries: 0,
      delivered: 0,
      rejected: 0,
      enqueueFailures: 0,
    };
    const insert = db.prepare('INSERT INTO batches(signal,payload) VALUES (?,?)');
    const head = db.prepare(
      'SELECT id,attempts,due FROM batches WHERE signal=? AND failed=0 ORDER BY id LIMIT 1',
    );
    const load = db.prepare('SELECT payload FROM batches WHERE id=?');
    const remove = db.prepare('DELETE FROM batches WHERE id=?');
    const retry = db.prepare('UPDATE batches SET attempts=attempts+1,due=? WHERE id=?');
    const fail = db.prepare('UPDATE batches SET failed=1 WHERE id=?');
    const requeue = db.prepare('UPDATE batches SET failed=0,attempts=0,due=0 WHERE failed=1');
    const pending = new Map<Signal, () => void>();
    const running = new Map<Signal, Promise<void>>();
    let started = false;
    let stopped = false;
    let closed = false;

    function report(error: unknown) {
      try {
        onError?.(error);
      } catch {
        /* A diagnostic callback cannot change delivery state. */
      }
    }

    // A pending head blocks only its own signal, preserving order without starving other signals.
    function schedule(signal: Signal, wait = 0) {
      if (!started || stopped || running.has(signal) || pending.has(signal)) return;
      const run = () => {
        pending.delete(signal);
        let next: number | undefined;
        const job = Promise.resolve()
          .then(() => deliver(signal))
          .then(
            (delay) => {
              next = delay;
            },
            (error) => {
              report(error);
              next = retryDelay;
            },
          )
          .finally(() => {
            running.delete(signal);
            if (next !== undefined) schedule(signal, next);
          });
        running.set(signal, job);
      };
      if (wait > 0) {
        const timer = setTimeout(run, Math.min(wait, 2147483647));
        pending.set(signal, () => clearTimeout(timer));
      } else {
        // Yield to I/O between ready batches without a minimum timer delay.
        const immediate = setImmediate(run);
        pending.set(signal, () => clearImmediate(immediate));
      }
    }

    function cancelPending() {
      for (const cancel of pending.values()) cancel();
      pending.clear();
    }

    async function deliver(signal: Signal): Promise<number | undefined> {
      const row = head.get(signal);
      if (!row) return;
      const wait = Number(row.due) - Date.now();
      if (wait > 0) return wait;
      const id = Number(row.id);
      const payload = load.get(id)!.payload as Uint8Array;
      let result: void | ExportResult;
      let batch: Batch;
      let count: number;
      try {
        batch = decodeBatch(signal, payload, 'protobuf');
        count = countItems(batch);
        if (!count) throw new Error('Expected stored records');
      } catch (cause) {
        fail.run(id);
        stats.failed++;
        report(
          new DeliveryError('Invalid stored ' + signal + ' batch', false, undefined, { cause }),
        );
        return 0;
      }
      try {
        result = await sink(batch);
      } catch (error) {
        if (closed) return;
        if (error instanceof DeliveryError && !error.retryable) {
          fail.run(id);
          stats.failed++;
          report(error);
          return 0;
        }
        const backoff = Math.min(60000, retryDelay * 2 ** Math.min(Number(row.attempts), 16));
        const guidance = error instanceof DeliveryError ? error.retryAfterMs : undefined;
        const now = Date.now();
        const delay = Math.max(
          Math.ceil(backoff * (0.8 + Math.random() * 0.4)),
          Math.min(guidance ?? 0, Number.MAX_SAFE_INTEGER - now),
        );
        retry.run(now + delay, id);
        stats.retries++;
        report(error);
        return delay;
      }
      if (closed) return;
      // Partial success is terminal. Replaying the batch would duplicate its accepted records.
      remove.run(id);
      stats.size--;
      stats.bytes -= payload.length;
      let rejected = result?.rejected ?? 0;
      if (!validRejectionCount(rejected, count)) {
        report(new DeliveryError('Invalid downstream rejection count', false));
        rejected = count;
      }
      stats.delivered += count - rejected;
      stats.rejected += rejected;
      if (result && (rejected || result.message)) {
        try {
          options.onPartialSuccess?.(signal, { rejected, message: result.message });
        } catch (error) {
          report(error);
        }
      }
      return 0;
    }

    function write(batch: Batch) {
      const payload = encodeBatch(batch, 'protobuf');
      try {
        if (closed) throw new DeliveryError('Queue is closed', true);
        if (payload.length > maxBytes)
          throw new PayloadTooLarge('Batch exceeds queue byte capacity');
        if (stats.size >= capacity || stats.bytes + payload.length > maxBytes)
          throw new DeliveryError('Queue is full', true);
        // In exclusive mode the completed INSERT is the acknowledgement boundary.
        insert.run(batch.signal, payload);
        stats.size++;
        stats.bytes += payload.length;
        schedule(batch.signal);
      } catch (error) {
        stats.enqueueFailures++;
        throw error;
      }
    }

    function retryFailed() {
      if (stopped) throw new Error('Queue is closing');
      const changed = Number(requeue.run().changes);
      stats.failed -= changed;
      cancelPending();
      for (const signal of signals) schedule(signal);
      return changed;
    }

    return {
      write,
      stats: (): QueueStats => ({ ...stats }),
      retryFailed,
      start() {
        if (options.retryFailed) retryFailed();
        started = true;
        for (const signal of signals) schedule(signal);
      },
      stop() {
        stopped = true;
        cancelPending();
        return Promise.all(running.values());
      },
      close() {
        closed = true;
        db.close();
      },
    };
  } catch (error) {
    db.close();
    throw error;
  }
}
