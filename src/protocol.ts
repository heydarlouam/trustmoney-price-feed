/**
 * TrustMoney Price Worker — downstream protocol v1.
 *
 * This module is the single definition of the frames exchanged between the
 * Cloudflare Price Hub and the Python Engine. It mirrors, field for field, the
 * strict client parser in `trustmoney_engine_v3`
 * (`src/trustmoney_engine/marketdata/price_feed.py`). A change here without the
 * matching Engine change is a correctness bug, not a style choice.
 *
 * Wire rules that the Engine enforces and this module must never break:
 *  - the first frame of a connection is a `connected` handshake carrying
 *    `protocolVersion: 1`, `service`, `provider` and an explicit `feed` status;
 *  - no `tick_event`, `resume_state` or `replay_complete` is emitted while the
 *    upstream feed is unhealthy (`connecting`, `handshaking`, `disconnected`,
 *    `error`);
 *  - a tick is delivered as `tick_event` with a stable `eventId`, a contiguous
 *    per-symbol `sequence` starting at 1 and a `streamEpoch >= 1`;
 *  - every tick must be acknowledged (durably appended by the Engine) before a
 *    later sequence may be delivered;
 *  - a resume answers with `resume_state` -> retained `tick_event`s ->
 *    `replay_complete` for each symbol, and `replay_complete` echoes the exact
 *    `highWatermark`/`streamEpoch` announced in `resume_state`.
 *
 * The module deliberately has no imports so it can be executed directly by the
 * Node test runner with type stripping.
 */

export const PROTOCOL_VERSION = 1;
export const PROTOCOL_SERVICE = "trustmoney-price-hub";
export const PROTOCOL_PROVIDER = "BiQuote";

export const SYMBOLS = [
  "XAUUSD",
  "XAGUSD",
  "BTCUSD",
  "ETHUSD",
  "UKOIL",
  "USOIL",
  "US30",
] as const;

export type SymbolName = (typeof SYMBOLS)[number];

export type FeedStatus =
  | "connecting"
  | "handshaking"
  | "subscribed"
  | "live"
  | "disconnected"
  | "error";

export type MarketStateValue = "open" | "closed" | "unknown";

/** Recovery reasons the Engine treats as replayable (it keeps the symbol pending). */
export const REPLAYABLE_RECOVERY_REASONS = [
  "upstream_feed_disconnected",
  "worker_restart_during_active_feed",
  "unacknowledged_retention_limit_reached",
  "durable_tick_append_failed",
  "tick_journal_state_unavailable",
] as const;

export const RECOVERY_REASON_UPSTREAM_DISCONNECTED = "upstream_feed_disconnected";
export const RECOVERY_REASON_RETENTION_LIMIT =
  "unacknowledged_retention_limit_reached";
export const RECOVERY_REASON_APPEND_FAILED = "durable_tick_append_failed";
export const RECOVERY_REASON_JOURNAL_UNAVAILABLE = "tick_journal_state_unavailable";
export const RECOVERY_REASON_ENGINE_AHEAD_OF_JOURNAL =
  "worker_journal_behind_engine_cursor";
export const RECOVERY_REASON_EPOCH_REGRESSION =
  "worker_stream_epoch_regression";

export function isSymbol(value: unknown): value is SymbolName {
  return (
    typeof value === "string" &&
    (SYMBOLS as readonly string[]).includes(value)
  );
}

export function isHealthyFeedStatus(status: FeedStatus): boolean {
  return status === "subscribed" || status === "live";
}

export interface ResumeCursor {
  sequence: number;
  streamEpoch: number;
}

export type ResumeCursors = Record<string, ResumeCursor>;

export type ClientFrame =
  | { type: "resume"; cursors: ResumeCursors }
  | {
      type: "ack";
      symbol: SymbolName;
      sequence: number;
      streamEpoch: number;
      eventId: string;
    }
  | { type: "ignored"; reason: string };

function isCount(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0;
}

/**
 * Parse one client-to-Worker frame. Anything unparsable is `ignored`: the
 * shipment is not authorized from an unverified frame, which keeps the failure
 * mode closed instead of guessing.
 */
export function parseClientFrame(raw: string): ClientFrame {
  let payload: unknown;
  try {
    payload = JSON.parse(raw);
  } catch {
    return { type: "ignored", reason: "malformed_json" };
  }
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    return { type: "ignored", reason: "frame_not_object" };
  }
  const frame = payload as Record<string, unknown>;
  if (frame.protocolVersion !== PROTOCOL_VERSION) {
    return { type: "ignored", reason: "unsupported_protocol_version" };
  }

  if (frame.type === "resume") {
    const rawCursors = frame.cursors;
    if (!rawCursors || typeof rawCursors !== "object" || Array.isArray(rawCursors)) {
      return { type: "ignored", reason: "resume_cursors_missing" };
    }
    const cursors: ResumeCursors = {};
    for (const [symbol, value] of Object.entries(
      rawCursors as Record<string, unknown>,
    )) {
      if (!isSymbol(symbol)) continue;
      if (!value || typeof value !== "object" || Array.isArray(value)) {
        return { type: "ignored", reason: "resume_cursor_invalid" };
      }
      const cursor = value as Record<string, unknown>;
      if (!isCount(cursor.sequence) || !isCount(cursor.streamEpoch)) {
        return { type: "ignored", reason: "resume_cursor_invalid" };
      }
      cursors[symbol] = {
        sequence: cursor.sequence,
        streamEpoch: cursor.streamEpoch,
      };
    }
    return { type: "resume", cursors };
  }

  if (frame.type === "ack") {
    if (
      !isSymbol(frame.symbol) ||
      !isCount(frame.sequence) ||
      frame.sequence < 1 ||
      !isCount(frame.streamEpoch) ||
      frame.streamEpoch < 1 ||
      typeof frame.eventId !== "string" ||
      frame.eventId.trim() === "" ||
      frame.eventId.length > 256
    ) {
      return { type: "ignored", reason: "ack_invalid" };
    }
    return {
      type: "ack",
      symbol: frame.symbol,
      sequence: frame.sequence,
      streamEpoch: frame.streamEpoch,
      eventId: frame.eventId,
    };
  }

  return { type: "ignored", reason: "unknown_frame_type" };
}

export interface ResumePlanInput {
  symbol: string;
  /** The durable cursor the Engine sent in its `resume`. `null` means first use. */
  cursor: ResumeCursor | null;
  /** Highest contiguous sequence durably retained by this Worker. */
  highWatermark: number;
  /** First sequence still present in the durable journal (1-based). */
  earliestRetainedSequence: number;
  /** The Worker's current durable stream epoch. */
  streamEpoch: number;
  /** A terminal recovery marker persisted by this Worker, if any. */
  recoveryReason: string | null;
}

export interface ResumePlan {
  symbol: SymbolName;
  acknowledgedSequence: number;
  earliestRetainedSequence: number;
  highWatermark: number;
  streamEpoch: number;
  recoveryRequired: boolean;
  recoveryReason: string | null;
  /** Inclusive replay range. `replayFrom > replayTo` means "nothing to replay". */
  replayFrom: number;
  replayTo: number;
}

/**
 * Decide what to announce and what to replay for one symbol.
 *
 * The Engine rejects `acknowledgedSequence > highWatermark`, requires an exact
 * `highWatermark`/`streamEpoch` echo in `replay_complete`, and — when
 * `recoveryRequired` is false — requires its own durable source sequence to
 * equal `highWatermark` afterwards. Retention gaps and cursor/epoch
 * incompatibilities therefore must surface as `recoveryRequired: true` instead
 * of an optimistic replay.
 */
export function planResume(input: ResumePlanInput): ResumePlan {
  const symbol = input.symbol as SymbolName;
  const engineSequence = isCount(input.cursor?.sequence)
    ? input.cursor.sequence
    : 0;
  const engineEpoch = isCount(input.cursor?.streamEpoch)
    ? input.cursor.streamEpoch
    : 0;
  const highWatermark = isCount(input.highWatermark) ? input.highWatermark : 0;
  const streamEpoch = Math.max(1, isCount(input.streamEpoch) ? input.streamEpoch : 1);
  const earliestRetained = Math.max(
    1,
    isCount(input.earliestRetainedSequence)
      ? input.earliestRetainedSequence
      : 1,
  );
  const acknowledgedSequence = Math.min(engineSequence, highWatermark);
  const replayTo = highWatermark;

  let recoveryReason: string | null = input.recoveryReason;
  if (recoveryReason === null) {
    if (engineSequence > highWatermark) {
      // The Engine has durably accepted events this Worker no longer has a
      // cursor for. Sequence continuity cannot be proven.
      recoveryReason = RECOVERY_REASON_ENGINE_AHEAD_OF_JOURNAL;
    } else if (engineSequence > 0 && engineSequence < earliestRetained - 1) {
      // Everything between the Engine cursor and the retained window is gone.
      recoveryReason = RECOVERY_REASON_RETENTION_LIMIT;
    } else if (engineEpoch > streamEpoch) {
      recoveryReason = RECOVERY_REASON_EPOCH_REGRESSION;
    }
  }

  const replayFrom =
    recoveryReason === null ? acknowledgedSequence + 1 : replayTo + 1;

  return {
    symbol,
    acknowledgedSequence,
    earliestRetainedSequence: earliestRetained,
    highWatermark,
    streamEpoch,
    recoveryRequired: recoveryReason !== null,
    recoveryReason,
    replayFrom,
    replayTo,
  };
}

// ---------------------------------------------------------------------------
// Frame builders. Every frame is returned already encoded so a frame stored in
// the durable journal is byte-identical to the frame sent on the wire.
// ---------------------------------------------------------------------------

function encode(frame: Record<string, unknown>): string {
  return JSON.stringify(frame);
}

export interface ConnectedFrameInput {
  feed: FeedStatus;
  prices: Record<string, unknown>;
  marketStates: Record<
    string,
    { marketState: MarketStateValue; source: string; checkedAt: string }
  >;
  timestamp: string;
}

export function connectedFrame(input: ConnectedFrameInput): string {
  return encode({
    type: "connected",
    service: PROTOCOL_SERVICE,
    provider: PROTOCOL_PROVIDER,
    protocolVersion: PROTOCOL_VERSION,
    feed: input.feed,
    prices: input.prices,
    marketStates: input.marketStates,
    timestamp: input.timestamp,
  });
}

export function feedStatusFrame(
  feed: FeedStatus,
  timestamp: string,
): string {
  return encode({
    type: "feed_status",
    protocolVersion: PROTOCOL_VERSION,
    feed,
    timestamp,
  });
}

export function marketStateFrame(input: {
  symbol: SymbolName;
  marketState: MarketStateValue;
  source: string;
  checkedAt: string;
}): string {
  return encode({
    type: "market_state",
    protocolVersion: PROTOCOL_VERSION,
    symbol: input.symbol,
    marketState: input.marketState,
    source: input.source,
    checkedAt: input.checkedAt,
  });
}

export function resumeRequiredFrame(): string {
  return encode({ type: "resume_required", protocolVersion: PROTOCOL_VERSION });
}

export function resumeStateFrame(plan: ResumePlan): string {
  return encode({
    type: "resume_state",
    protocolVersion: PROTOCOL_VERSION,
    symbol: plan.symbol,
    acknowledgedSequence: plan.acknowledgedSequence,
    highWatermark: plan.highWatermark,
    earliestRetainedSequence: plan.earliestRetainedSequence,
    streamEpoch: plan.streamEpoch,
    recoveryRequired: plan.recoveryRequired,
    ...(plan.recoveryReason === null
      ? {}
      : { recoveryReason: plan.recoveryReason }),
  });
}

export function replayCompleteFrame(plan: ResumePlan): string {
  return encode({
    type: "replay_complete",
    protocolVersion: PROTOCOL_VERSION,
    symbol: plan.symbol,
    highWatermark: plan.highWatermark,
    streamEpoch: plan.streamEpoch,
    recoveryRequired: plan.recoveryRequired,
  });
}

export interface TickEventFrameInput {
  symbol: SymbolName;
  eventId: string;
  sequence: number;
  streamEpoch: number;
  bid: number;
  ask: number;
  mid: number;
  timestamp: string;
  receivedAt: string;
}

export function tickEventFrame(input: TickEventFrameInput): string {
  return encode({
    type: "tick_event",
    protocolVersion: PROTOCOL_VERSION,
    eventId: input.eventId,
    sequence: input.sequence,
    streamEpoch: input.streamEpoch,
    symbol: input.symbol,
    bid: input.bid,
    ask: input.ask,
    mid: input.mid,
    timestamp: input.timestamp,
    receivedAt: input.receivedAt,
    source: PROTOCOL_PROVIDER,
    marketState: "open",
  });
}

export function ackConfirmedFrame(input: {
  symbol: SymbolName;
  sequence: number;
  streamEpoch: number;
  eventId: string;
}): string {
  return encode({
    type: "ack_confirmed",
    protocolVersion: PROTOCOL_VERSION,
    symbol: input.symbol,
    sequence: input.sequence,
    streamEpoch: input.streamEpoch,
    eventId: input.eventId,
  });
}

export function recoveryRequiredFrame(
  symbol: SymbolName,
  reason: string,
): string {
  return encode({
    type: "recovery_required",
    protocolVersion: PROTOCOL_VERSION,
    symbol,
    reason,
  });
}

export function protocolErrorFrame(code: string, detail?: string): string {
  return encode({
    type: "protocol_error",
    protocolVersion: PROTOCOL_VERSION,
    code,
    ...(detail === undefined ? {} : { detail }),
  });
}

/** The stable per-tick identity the Engine persists for duplicate detection. */
export function tickEventId(
  symbol: SymbolName,
  streamEpoch: number,
  sequence: number,
): string {
  return `${streamEpoch}:${symbol}:${sequence}`;
}
