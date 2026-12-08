/**
 * Durable, per-symbol tick journal for the Price Hub Durable Object.
 *
 * The Engine ACKs a `tick_event` only after it has durably appended it. This
 * journal is the Worker side of that contract: every delivered event is stored
 * before it is broadcast, sequence numbers are contiguous per symbol starting
 * at 1, the retained window supports replay after a reconnect, and the
 * acknowledged cursor decides what may be pruned.
 *
 * All statements are executed against the Durable Object's SQLite storage and
 * the mutating calls are wrapped in a synchronous transaction, so an append and
 * its cursor increment are committed together or not at all.
 */

export type SqlRow = Record<string, unknown>;

export interface SqlCursorLike {
  toArray(): SqlRow[];
}

export type SqlExec = (query: string, ...bindings: unknown[]) => SqlCursorLike;

export type TransactionRunner = <T>(closure: () => T) => T;

export interface AppendInput {
  symbol: string;
  /** Builds the exact wire frame for the reserved sequence. */
  build: (
    sequence: number,
    streamEpoch: number,
  ) => { eventId: string; frame: string };
}

export interface AppendResult {
  sequence: number;
  streamEpoch: number;
  eventId: string;
  frame: string;
}

export interface JournalSnapshotEntry {
  highWatermark: number;
  acknowledgedSequence: number;
  earliestRetainedSequence: number;
  streamEpoch: number;
  recoveryReason: string | null;
}

export interface JournalCursor {
  nextSequence: number;
  acknowledgedSequence: number;
  streamEpoch: number;
}

function asInteger(value: unknown, fallback: number): number {
  const parsed = typeof value === "bigint" ? Number(value) : Number(value);
  return Number.isFinite(parsed) ? Math.trunc(parsed) : fallback;
}

function asString(value: unknown): string {
  return typeof value === "string" ? value : String(value ?? "");
}

export class TickJournal {
  constructor(
    private readonly sql: SqlExec,
    private readonly transaction: TransactionRunner = (closure) => closure(),
    private readonly maxUnacknowledgedPerSymbol = 5_000,
  ) {
    this.sql(
      `CREATE TABLE IF NOT EXISTS price_tick_journal (
         symbol TEXT NOT NULL,
         sequence INTEGER NOT NULL,
         event_id TEXT NOT NULL,
         stream_epoch INTEGER NOT NULL,
         frame TEXT NOT NULL,
         created_at_ms INTEGER NOT NULL,
         PRIMARY KEY (symbol, sequence)
       )`,
    );
    this.sql(
      `CREATE TABLE IF NOT EXISTS price_tick_cursor (
         symbol TEXT PRIMARY KEY,
         next_sequence INTEGER NOT NULL,
         acknowledged_sequence INTEGER NOT NULL,
         stream_epoch INTEGER NOT NULL
       )`,
    );
    this.sql(
      `CREATE TABLE IF NOT EXISTS price_tick_recovery (
         symbol TEXT PRIMARY KEY,
         reason TEXT NOT NULL,
         recorded_at_ms INTEGER NOT NULL
       )`,
    );
    this.sql(
      `CREATE TABLE IF NOT EXISTS price_stream_epoch (
         id INTEGER PRIMARY KEY CHECK (id = 1),
         stream_epoch INTEGER NOT NULL
       )`,
    );
    this.sql(
      `INSERT OR IGNORE INTO price_stream_epoch (id, stream_epoch) VALUES (1, 1)`,
    );
  }

  currentEpoch(): number {
    const row = this.sql(
      `SELECT stream_epoch FROM price_stream_epoch WHERE id = 1`,
    ).toArray()[0];
    return Math.max(1, asInteger(row?.stream_epoch, 1));
  }

  /** Start a new upstream stream session and return its epoch. */
  beginStream(): number {
    return this.transaction(() => {
      this.sql(
        `UPDATE price_stream_epoch SET stream_epoch = stream_epoch + 1 WHERE id = 1`,
      );
      return this.currentEpoch();
    });
  }

  cursor(symbol: string): JournalCursor {
    const row = this.sql(
      `SELECT next_sequence, acknowledged_sequence, stream_epoch
         FROM price_tick_cursor WHERE symbol = ?`,
      symbol,
    ).toArray()[0];
    if (!row) {
      return {
        nextSequence: 1,
        acknowledgedSequence: 0,
        streamEpoch: this.currentEpoch(),
      };
    }
    return {
      nextSequence: Math.max(1, asInteger(row.next_sequence, 1)),
      acknowledgedSequence: Math.max(
        0,
        asInteger(row.acknowledged_sequence, 0),
      ),
      streamEpoch: Math.max(1, asInteger(row.stream_epoch, 1)),
    };
  }

  /**
   * Highest sequence ever assigned to this symbol.
   *
   * Pruning deletes acknowledged rows, so `MAX(sequence)` alone collapses to
   * zero once the Engine has ACKed everything. The watermark must not move
   * backwards: the Engine compares its durable cursor against it on resume (a
   * zero watermark looks like "the Engine is ahead of the journal") and
   * `markUpstreamDiscontinuity` uses `hasHistory` to decide whether a lost
   * upstream session can have hidden ticks. The cursor row survives pruning, so
   * `next_sequence - 1` is the durable floor for the watermark.
   */
  highWatermark(symbol: string): number {
    const row = this.sql(
      `SELECT MAX(sequence) AS highest FROM price_tick_journal WHERE symbol = ?`,
      symbol,
    ).toArray()[0];
    const retained = Math.max(0, asInteger(row?.highest, 0));
    const assigned = Math.max(0, this.cursor(symbol).nextSequence - 1);
    return Math.max(retained, assigned);
  }

  hasHistory(symbol: string): boolean {
    return this.highWatermark(symbol) > 0;
  }

  /** First sequence still retained. `highWatermark + 1` when nothing is stored. */
  earliestRetained(symbol: string): number {
    const row = this.sql(
      `SELECT MIN(sequence) AS lowest FROM price_tick_journal WHERE symbol = ?`,
      symbol,
    ).toArray()[0];
    const lowest = asInteger(row?.lowest, 0);
    return lowest > 0 ? lowest : this.highWatermark(symbol) + 1;
  }

  unacknowledgedCount(symbol: string): number {
    const cursor = this.cursor(symbol);
    return Math.max(0, this.highWatermark(symbol) - cursor.acknowledgedSequence);
  }

  recoveryReason(symbol: string): string | null {
    const row = this.sql(
      `SELECT reason FROM price_tick_recovery WHERE symbol = ?`,
      symbol,
    ).toArray()[0];
    return row && typeof row.reason === "string" ? row.reason : null;
  }

  recoveryReasons(): Record<string, string> {
    const rows = this.sql(`SELECT symbol, reason FROM price_tick_recovery`).toArray();
    const reasons: Record<string, string> = {};
    for (const row of rows) {
      reasons[asString(row.symbol)] = asString(row.reason);
    }
    return reasons;
  }

  markRecovery(symbol: string, reason: string): void {
    this.sql(
      `INSERT INTO price_tick_recovery (symbol, reason, recorded_at_ms)
         VALUES (?, ?, ?)
       ON CONFLICT(symbol) DO UPDATE SET reason = excluded.reason,
         recorded_at_ms = excluded.recorded_at_ms`,
      symbol,
      reason,
      Date.now(),
    );
  }

  clearRecovery(symbol?: string): void {
    if (symbol === undefined) {
      this.sql(`DELETE FROM price_tick_recovery`);
      return;
    }
    this.sql(`DELETE FROM price_tick_recovery WHERE symbol = ?`, symbol);
  }

  /**
   * Reserve the next contiguous sequence, build and persist its frame.
   * Returns `null` when the unacknowledged retention window is exhausted: the
   * symbol must be treated as recovery-required rather than delivering a gap.
   */
  append(input: AppendInput): AppendResult | null {
    return this.transaction(() => {
      const streamEpoch = this.currentEpoch();
      const existing = this.sql(
        `SELECT next_sequence, acknowledged_sequence FROM price_tick_cursor WHERE symbol = ?`,
        input.symbol,
      ).toArray()[0];
      const sequence = existing
        ? Math.max(1, asInteger(existing.next_sequence, 1))
        : 1;
      const acknowledged = existing
        ? Math.max(0, asInteger(existing.acknowledged_sequence, 0))
        : 0;
      if (sequence - 1 - acknowledged >= this.maxUnacknowledgedPerSymbol) {
        return null;
      }
      const built = input.build(sequence, streamEpoch);
      this.sql(
        `INSERT INTO price_tick_journal
           (symbol, sequence, event_id, stream_epoch, frame, created_at_ms)
           VALUES (?, ?, ?, ?, ?, ?)`,
        input.symbol,
        sequence,
        built.eventId,
        streamEpoch,
        built.frame,
        Date.now(),
      );
      this.sql(
        `INSERT INTO price_tick_cursor
           (symbol, next_sequence, acknowledged_sequence, stream_epoch)
           VALUES (?, ?, ?, ?)
         ON CONFLICT(symbol) DO UPDATE SET
           next_sequence = excluded.next_sequence,
           stream_epoch = excluded.stream_epoch`,
        input.symbol,
        sequence + 1,
        acknowledged,
        streamEpoch,
      );
      return { sequence, streamEpoch, eventId: built.eventId, frame: built.frame };
    });
  }

  /** Retained frames in `[from, to]`, in ascending sequence order. */
  retainedFrames(symbol: string, from: number, to: number): string[] {
    if (from > to) return [];
    return this.sql(
      `SELECT frame FROM price_tick_journal
         WHERE symbol = ? AND sequence >= ? AND sequence <= ?
         ORDER BY sequence ASC`,
      symbol,
      from,
      to,
    )
      .toArray()
      .map((row) => asString(row.frame));
  }

  /**
   * Record an Engine acknowledgement. Returns false when the ack does not match
   * a retained event identity, in which case nothing is pruned.
   */
  recordAck(
    symbol: string,
    sequence: number,
    streamEpoch: number,
    eventId: string,
  ): boolean {
    return this.transaction(() => {
      const row = this.sql(
        `SELECT event_id, stream_epoch FROM price_tick_journal
           WHERE symbol = ? AND sequence = ?`,
        symbol,
        sequence,
      ).toArray()[0];
      if (!row) return false;
      if (asString(row.event_id) !== eventId) return false;
      if (asInteger(row.stream_epoch, 0) !== streamEpoch) return false;

      const cursor = this.cursor(symbol);
      const acknowledged = Math.max(cursor.acknowledgedSequence, sequence);
      this.sql(
        `UPDATE price_tick_cursor SET acknowledged_sequence = ? WHERE symbol = ?`,
        acknowledged,
        symbol,
      );
      this.sql(
        `DELETE FROM price_tick_journal WHERE symbol = ? AND sequence <= ?`,
        symbol,
        acknowledged,
      );
      return true;
    });
  }

  /** Observability snapshot for `/health`. */
  snapshot(): Record<string, JournalSnapshotEntry> {
    const symbols = this.sql(`SELECT symbol FROM price_tick_cursor`)
      .toArray()
      .map((row) => asString(row.symbol));
    const snapshot: Record<string, JournalSnapshotEntry> = {};
    for (const symbol of symbols) {
      const cursor = this.cursor(symbol);
      snapshot[symbol] = {
        highWatermark: this.highWatermark(symbol),
        acknowledgedSequence: cursor.acknowledgedSequence,
        earliestRetainedSequence: this.earliestRetained(symbol),
        streamEpoch: cursor.streamEpoch,
        recoveryReason: this.recoveryReason(symbol),
      };
    }
    return snapshot;
  }
}
