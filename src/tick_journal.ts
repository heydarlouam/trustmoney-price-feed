export const PRICE_SYMBOLS = ["XAUUSD","XAGUSD","BTCUSD","ETHUSD","UKOIL","USOIL","US30"] as const;
export type PriceSymbol = (typeof PRICE_SYMBOLS)[number];
export const TICK_PROTOCOL_VERSION = 1;
export const DEFAULT_MAX_UNACKED_TICKS_PER_SYMBOL = 1_000_000;

type Row = Record<string, unknown>;
interface Cursor { toArray(): Row[] }
interface Sql { exec(query: string, ...values: unknown[]): Cursor }
export interface TickJournalStorage { sql: Sql; transactionSync<T>(fn: () => T): T }

export interface TickInput {
  symbol: PriceSymbol; bid: number; ask: number; mid: number;
  timestamp: string; receivedAt: string; source: "BiQuote"; marketState: "open";
}
export interface TickEvent extends TickInput {
  type: "tick_event"; protocolVersion: 1; eventId: string;
  sequence: number; streamEpoch: number;
}
export interface EngineCursor { sequence: number; streamEpoch: number }
export interface TickCursor {
  symbol: PriceSymbol; nextSequence: number; ackedSequence: number; ackedEpoch: number;
  recoveryRequired: boolean; recoveryReason: string | null;
}
export interface ResumeState {
  symbol: PriceSymbol; acknowledgedSequence: number; highWatermark: number;
  earliestRetainedSequence: number; streamEpoch: number;
  recoveryRequired: boolean; recoveryReason: string | null;
}
export class TickJournalError extends Error {
  readonly code: string;
  constructor(code: string) { super(code); this.code = code; this.name = "TickJournalError"; }
}
export type AppendResult =
  | { accepted: true; event: TickEvent }
  | { accepted: false; recoveryRequired: true; reason: string };

export class TickJournal {
  private readonly storage: TickJournalStorage;
  private readonly maxUnacked: number;
  private readonly makeEventId: () => string;
  constructor(storage: TickJournalStorage, options: {
    maxUnackedTicksPerSymbol?: number; eventIdFactory?: () => string;
  } = {}) {
    this.storage = storage;
    this.maxUnacked = options.maxUnackedTicksPerSymbol ?? DEFAULT_MAX_UNACKED_TICKS_PER_SYMBOL;
    this.makeEventId = options.eventIdFactory ?? (() => crypto.randomUUID());
    if (!Number.isSafeInteger(this.maxUnacked) || this.maxUnacked < 1) {
      throw new Error("max_unacked_ticks_per_symbol_must_be_positive_integer");
    }
    this.initialize();
  }

  private rows<T extends Row = Row>(sql: string, ...values: unknown[]): T[] {
    return this.storage.sql.exec(sql, ...values).toArray() as T[];
  }
  private initialize(): void {
    this.storage.transactionSync(() => {
      this.storage.sql.exec("CREATE TABLE IF NOT EXISTS tick_meta (id INTEGER PRIMARY KEY CHECK(id=1), stream_epoch INTEGER NOT NULL, upstream_session_active INTEGER NOT NULL)");
      this.storage.sql.exec("INSERT OR IGNORE INTO tick_meta (id,stream_epoch,upstream_session_active) VALUES (1,0,0)");
      this.storage.sql.exec("CREATE TABLE IF NOT EXISTS tick_cursors (symbol TEXT PRIMARY KEY, next_sequence INTEGER NOT NULL, acked_sequence INTEGER NOT NULL, acked_epoch INTEGER NOT NULL, recovery_required INTEGER NOT NULL, recovery_reason TEXT)");
      this.storage.sql.exec("CREATE TABLE IF NOT EXISTS tick_events (symbol TEXT NOT NULL, sequence INTEGER NOT NULL, stream_epoch INTEGER NOT NULL, event_id TEXT NOT NULL UNIQUE, payload_json TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(symbol,sequence))");
      this.storage.sql.exec("CREATE INDEX IF NOT EXISTS idx_tick_events_symbol_sequence ON tick_events(symbol,sequence)");
      for (const symbol of PRICE_SYMBOLS) {
        this.storage.sql.exec("INSERT OR IGNORE INTO tick_cursors (symbol,next_sequence,acked_sequence,acked_epoch,recovery_required,recovery_reason) VALUES (?,1,0,0,0,NULL)", symbol);
      }
    });
  }
  private meta(): Row {
    const row = this.rows("SELECT stream_epoch,upstream_session_active FROM tick_meta WHERE id=1")[0];
    if (!row) throw new TickJournalError("tick_meta_missing");
    return row;
  }
  getCursor(symbol: PriceSymbol): TickCursor {
    const r = this.rows("SELECT symbol,next_sequence,acked_sequence,acked_epoch,recovery_required,recovery_reason FROM tick_cursors WHERE symbol=?", symbol)[0];
    if (!r) throw new TickJournalError("tick_cursor_missing");
    return {
      symbol, nextSequence: Number(r.next_sequence), ackedSequence: Number(r.acked_sequence),
      ackedEpoch: Number(r.acked_epoch), recoveryRequired: Number(r.recovery_required) === 1,
      recoveryReason: typeof r.recovery_reason === "string" ? r.recovery_reason : null,
    };
  }
  getCurrentStreamEpoch(): number { return Number(this.meta().stream_epoch); }
  getLatestSequence(symbol: PriceSymbol): number { return this.getCursor(symbol).nextSequence - 1; }
  getUnackedCount(symbol: PriceSymbol): number {
    return Number(this.rows("SELECT COUNT(*) AS count FROM tick_events WHERE symbol=?", symbol)[0]?.count ?? 0);
  }
  private setRecovery(symbol: PriceSymbol, reason: string): void {
    this.storage.sql.exec("UPDATE tick_cursors SET recovery_required=1,recovery_reason=COALESCE(recovery_reason,?) WHERE symbol=?", reason, symbol);
  }
  markRecoveryRequired(symbol: PriceSymbol, reason: string): void {
    this.storage.transactionSync(() => this.setRecovery(symbol, reason));
  }
  getRecoveryRequiredSymbols(): Record<string,string> {
    return Object.fromEntries(this.rows("SELECT symbol,recovery_reason FROM tick_cursors WHERE recovery_required=1").map(r => [
      String(r.symbol), typeof r.recovery_reason === "string" ? r.recovery_reason : "recovery_required",
    ]));
  }
  beginUpstreamSession(): number {
    return this.storage.transactionSync(() => {
      const m = this.meta();
      if (Number(m.upstream_session_active) === 1) {
        for (const symbol of PRICE_SYMBOLS) {
          this.setRecovery(symbol, "worker_restart_during_active_feed");
        }
      }
      const epoch = Number(m.stream_epoch) + 1;
      this.storage.sql.exec("UPDATE tick_meta SET stream_epoch=?,upstream_session_active=1 WHERE id=1", epoch);
      return epoch;
    });
  }
  markUpstreamDisconnected(reason = "upstream_feed_disconnected"): boolean {
    return this.storage.transactionSync(() => {
      if (Number(this.meta().upstream_session_active) !== 1) return false;
      // The BiQuote upstream session is shared; no symbol can be assumed continuous across its outage.
      for (const symbol of PRICE_SYMBOLS) this.setRecovery(symbol, reason);
      this.storage.sql.exec("UPDATE tick_meta SET upstream_session_active=0 WHERE id=1");
      return true;
    });
  }
  appendTick(input: TickInput): AppendResult {
    try {
      const eventId = this.makeEventId();
      if (typeof eventId !== "string" || eventId.length === 0) {
        throw new TickJournalError("event_id_generation_failed");
      }
      return this.storage.transactionSync(() => {
        const c = this.getCursor(input.symbol);
        if (c.recoveryRequired) return { accepted: false, recoveryRequired: true, reason: c.recoveryReason ?? "recovery_required" };
        if (this.getUnackedCount(input.symbol) >= this.maxUnacked) {
          this.setRecovery(input.symbol, "unacknowledged_retention_limit_reached");
          return { accepted: false, recoveryRequired: true, reason: "unacknowledged_retention_limit_reached" };
        }
        const event: TickEvent = {
          type: "tick_event", protocolVersion: 1, eventId, ...input,
          sequence: c.nextSequence, streamEpoch: this.getCurrentStreamEpoch(),
        };
        this.storage.sql.exec("INSERT INTO tick_events (symbol,sequence,stream_epoch,event_id,payload_json,created_at) VALUES (?,?,?,?,?,?)",
          event.symbol,event.sequence,event.streamEpoch,event.eventId,JSON.stringify(event),event.receivedAt);
        this.storage.sql.exec("UPDATE tick_cursors SET next_sequence=? WHERE symbol=?",event.sequence+1,input.symbol);
        return { accepted: true, event };
      });
    } catch {
      try { this.markRecoveryRequired(input.symbol,"durable_tick_append_failed"); } catch { /* fail closed in caller memory too */ }
      return { accepted: false, recoveryRequired: true, reason: "durable_tick_append_failed" };
    }
  }
  acknowledge(input: { symbol: PriceSymbol; sequence: number; streamEpoch: number; eventId: string }): { duplicate: boolean; acknowledgedSequence: number } {
    if (!Number.isSafeInteger(input.sequence) || input.sequence < 1 ||
        !Number.isSafeInteger(input.streamEpoch) || input.streamEpoch < 1 ||
        typeof input.eventId !== "string" || input.eventId.length === 0) {
      throw new TickJournalError("invalid_ack");
    }
    type AckOutcome =
      | { ok: true; duplicate: boolean; acknowledgedSequence: number }
      | { ok: false; code: string };
    const outcome = this.storage.transactionSync<AckOutcome>(() => {
      const c = this.getCursor(input.symbol);
      if (input.sequence <= c.ackedSequence) {
        return { ok: true, duplicate: true, acknowledgedSequence: c.ackedSequence };
      }
      if (input.sequence !== c.ackedSequence + 1) {
        return { ok: false, code: "ack_non_contiguous" };
      }
      const e = this.rows(
        "SELECT stream_epoch,event_id FROM tick_events WHERE symbol=? AND sequence=?",
        input.symbol, input.sequence,
      )[0];
      if (!e) {
        this.setRecovery(input.symbol, "acknowledged_event_missing");
        return { ok: false, code: "acknowledged_event_missing" };
      }
      if (Number(e.stream_epoch) !== input.streamEpoch || e.event_id !== input.eventId) {
        this.setRecovery(input.symbol, "acknowledged_event_identity_mismatch");
        return { ok: false, code: "acknowledged_event_identity_mismatch" };
      }
      this.storage.sql.exec(
        "UPDATE tick_cursors SET acked_sequence=?,acked_epoch=? WHERE symbol=?",
        input.sequence, input.streamEpoch, input.symbol,
      );
      this.storage.sql.exec(
        "DELETE FROM tick_events WHERE symbol=? AND sequence<=?",
        input.symbol, input.sequence,
      );
      return { ok: true, duplicate: false, acknowledgedSequence: input.sequence };
    });
    if (!outcome.ok) throw new TickJournalError(outcome.code);
    return { duplicate: outcome.duplicate, acknowledgedSequence: outcome.acknowledgedSequence };
  }
  reconcileResume(symbol: PriceSymbol, engine: EngineCursor): ResumeState {
    if (!Number.isSafeInteger(engine.sequence) || engine.sequence < 0 || !Number.isSafeInteger(engine.streamEpoch) || engine.streamEpoch < 0) {
      throw new TickJournalError("invalid_engine_resume_cursor");
    }
    return this.storage.transactionSync(() => {
      let c = this.getCursor(symbol);
      let latest = c.nextSequence - 1;
      let reason: string | null = null;
      if (engine.sequence < c.ackedSequence) reason = "engine_cursor_behind_worker_ack";
      else if (engine.sequence > latest) reason = "engine_cursor_ahead_of_worker_sequence";
      else if (engine.sequence === c.ackedSequence && engine.sequence > 0 && engine.streamEpoch !== c.ackedEpoch) reason = "engine_cursor_epoch_mismatch";
      else if (engine.sequence > c.ackedSequence) {
        const prefix = this.rows("SELECT sequence,stream_epoch FROM tick_events WHERE symbol=? AND sequence>? AND sequence<=? ORDER BY sequence",
          symbol,c.ackedSequence,engine.sequence);
        const count = engine.sequence - c.ackedSequence;
        const contiguous = prefix.length === count && prefix.every((r,i) => Number(r.sequence) === c.ackedSequence+i+1);
        const lastEpoch = prefix.length ? Number(prefix[prefix.length-1].stream_epoch) : 0;
        if (!contiguous || lastEpoch !== engine.streamEpoch) reason = "worker_retention_gap_before_engine_cursor";
        else {
          this.storage.sql.exec("UPDATE tick_cursors SET acked_sequence=?,acked_epoch=? WHERE symbol=?",engine.sequence,engine.streamEpoch,symbol);
          this.storage.sql.exec("DELETE FROM tick_events WHERE symbol=? AND sequence<=?",symbol,engine.sequence);
        }
      }
      c = this.getCursor(symbol); latest = c.nextSequence - 1;
      const pending = this.rows("SELECT sequence FROM tick_events WHERE symbol=? AND sequence>? ORDER BY sequence",symbol,engine.sequence);
      const expected = Math.max(0,latest-engine.sequence);
      if ((pending.length !== expected || !pending.every((r,i) => Number(r.sequence) === engine.sequence+i+1)) && reason === null) reason = "worker_retention_gap";
      if (reason !== null) {
        // A newly detected cursor/retention gap is more specific and more
        // restrictive than an earlier replayable interruption reason.
        this.storage.sql.exec(
          "UPDATE tick_cursors SET recovery_required=1,recovery_reason=? WHERE symbol=?",
          reason, symbol,
        );
      }
      c = this.getCursor(symbol);
      return {
        symbol, acknowledgedSequence: c.ackedSequence, highWatermark: latest,
        earliestRetainedSequence: pending.length ? Number(pending[0].sequence) : latest+1,
        streamEpoch: this.getCurrentStreamEpoch(), recoveryRequired: c.recoveryRequired,
        recoveryReason: c.recoveryReason,
      };
    });
  }
  listEvents(symbol: PriceSymbol, after: number, through: number, limit: number): TickEvent[] {
    if (!Number.isSafeInteger(after) || !Number.isSafeInteger(through) || !Number.isSafeInteger(limit) || after < 0 || through < after || limit < 1) {
      throw new TickJournalError("invalid_tick_replay_range");
    }
    return this.rows("SELECT payload_json FROM tick_events WHERE symbol=? AND sequence>? AND sequence<=? ORDER BY sequence LIMIT ?",
      symbol,after,through,limit).map(r => JSON.parse(String(r.payload_json)) as TickEvent);
  }
}
