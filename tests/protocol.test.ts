import assert from "node:assert/strict";
import test from "node:test";

import {
  PROTOCOL_PROVIDER,
  PROTOCOL_SERVICE,
  PROTOCOL_VERSION,
  RECOVERY_REASON_ENGINE_AHEAD_OF_JOURNAL,
  RECOVERY_REASON_EPOCH_REGRESSION,
  RECOVERY_REASON_RETENTION_LIMIT,
  RECOVERY_REASON_UPSTREAM_DISCONNECTED,
  REPLAYABLE_RECOVERY_REASONS,
  SYMBOLS,
  ackConfirmedFrame,
  connectedFrame,
  feedStatusFrame,
  marketStateFrame,
  memoryResumePlan,
  parseClientFrame,
  planResume,
  protocolErrorFrame,
  recoveryRequiredFrame,
  replayCompleteFrame,
  resumeRequiredFrame,
  resumeStateFrame,
  tickEventFrame,
  tickEventId,
  type ResumePlanInput,
} from "../src/protocol.ts";

const planInput = (overrides: Partial<ResumePlanInput> = {}): ResumePlanInput => ({
  symbol: "XAUUSD",
  cursor: null,
  highWatermark: 0,
  earliestRetainedSequence: 1,
  streamEpoch: 1,
  recoveryReason: null,
  ...overrides,
});

test("protocol identity matches the Engine contract", () => {
  assert.equal(PROTOCOL_VERSION, 1);
  assert.equal(PROTOCOL_SERVICE, "trustmoney-price-hub");
  assert.equal(PROTOCOL_PROVIDER, "BiQuote");
  assert.equal(SYMBOLS.length, 7);
  assert.deepEqual(new Set(SYMBOLS).size, 7);
});

test("replayable recovery reasons mirror the Engine allowlist", () => {
  assert.deepEqual(
    [...REPLAYABLE_RECOVERY_REASONS].sort(),
    [
      "durable_tick_append_failed",
      "tick_journal_state_unavailable",
      "unacknowledged_retention_limit_reached",
      "upstream_feed_disconnected",
      "worker_restart_during_active_feed",
    ],
  );
});

test("a first-use symbol announces an empty, non-recovering resume", () => {
  const plan = planResume(planInput());

  assert.equal(plan.acknowledgedSequence, 0);
  assert.equal(plan.highWatermark, 0);
  assert.equal(plan.streamEpoch, 1);
  assert.equal(plan.recoveryRequired, false);
  assert.equal(plan.recoveryReason, null);
  assert.ok(plan.replayFrom > plan.replayTo);
});

test("memory-only resume rebases exactly to the Engine durable cursor", () => {
  const plan = memoryResumePlan(
    "XAUUSD",
    { sequence: 87, streamEpoch: 12 },
    13,
  );
  assert.equal(plan.acknowledgedSequence, 87);
  assert.equal(plan.highWatermark, 87);
  assert.equal(plan.earliestRetainedSequence, 88);
  assert.equal(plan.streamEpoch, 13);
  assert.equal(plan.recoveryRequired, false);
  assert.equal(plan.recoveryReason, null);
  assert.equal(plan.replayFrom, 88);
  assert.equal(plan.replayTo, 87);
});

test("a fully caught-up cursor replays nothing", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 12, streamEpoch: 2 },
      highWatermark: 12,
      earliestRetainedSequence: 13,
      streamEpoch: 3,
    }),
  );

  assert.equal(plan.acknowledgedSequence, 12);
  assert.equal(plan.recoveryRequired, false);
  assert.ok(plan.replayFrom > plan.replayTo);
});

test("an unacknowledged retained window is replayed in order", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 3, streamEpoch: 1 },
      highWatermark: 9,
      earliestRetainedSequence: 1,
      streamEpoch: 1,
    }),
  );

  assert.equal(plan.replayFrom, 4);
  assert.equal(plan.replayTo, 9);
  assert.equal(plan.recoveryRequired, false);
});

test("a cursor behind the retained window fails closed with a replayable reason", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 2, streamEpoch: 1 },
      highWatermark: 9,
      earliestRetainedSequence: 5,
    }),
  );

  assert.equal(plan.recoveryRequired, true);
  assert.equal(plan.recoveryReason, RECOVERY_REASON_RETENTION_LIMIT);
  assert.ok(plan.replayFrom > plan.replayTo);
  assert.ok(
    REPLAYABLE_RECOVERY_REASONS.includes(
      plan.recoveryReason as (typeof REPLAYABLE_RECOVERY_REASONS)[number],
    ),
  );
});

test("an engine cursor exactly one before the window is still replayable", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 4, streamEpoch: 1 },
      highWatermark: 9,
      earliestRetainedSequence: 5,
    }),
  );

  assert.equal(plan.recoveryRequired, false);
  assert.equal(plan.replayFrom, 5);
});

test("an engine cursor ahead of the journal is never acknowledged as equal", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 20, streamEpoch: 1 },
      highWatermark: 3,
      earliestRetainedSequence: 1,
    }),
  );

  assert.equal(plan.acknowledgedSequence, 3);
  assert.ok(plan.acknowledgedSequence <= plan.highWatermark);
  assert.equal(plan.recoveryRequired, true);
  assert.equal(plan.recoveryReason, RECOVERY_REASON_ENGINE_AHEAD_OF_JOURNAL);
});

test("a persisted recovery marker keeps the symbol blocked", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 2, streamEpoch: 1 },
      highWatermark: 2,
      earliestRetainedSequence: 3,
      recoveryReason: RECOVERY_REASON_UPSTREAM_DISCONNECTED,
    }),
  );

  assert.equal(plan.recoveryRequired, true);
  assert.equal(plan.recoveryReason, RECOVERY_REASON_UPSTREAM_DISCONNECTED);
});

test("an engine epoch ahead of the Worker is a continuity gap", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 5, streamEpoch: 9 },
      highWatermark: 5,
      earliestRetainedSequence: 6,
      streamEpoch: 4,
    }),
  );

  assert.equal(plan.recoveryRequired, true);
  assert.equal(plan.recoveryReason, RECOVERY_REASON_EPOCH_REGRESSION);
});

test("a new Worker epoch with the same sequence is accepted", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 5, streamEpoch: 1 },
      highWatermark: 5,
      earliestRetainedSequence: 6,
      streamEpoch: 2,
    }),
  );

  assert.equal(plan.recoveryRequired, false);
  assert.equal(plan.streamEpoch, 2);
});

test("resume_state and replay_complete echo the same watermark and epoch", () => {
  const plan = planResume(
    planInput({
      cursor: { sequence: 1, streamEpoch: 2 },
      highWatermark: 4,
      earliestRetainedSequence: 1,
      streamEpoch: 2,
    }),
  );

  const resumeState = JSON.parse(resumeStateFrame(plan)) as Record<string, unknown>;
  const replayComplete = JSON.parse(replayCompleteFrame(plan)) as Record<
    string,
    unknown
  >;

  assert.equal(resumeState.type, "resume_state");
  assert.equal(resumeState.protocolVersion, 1);
  assert.equal(resumeState.symbol, "XAUUSD");
  assert.equal(resumeState.acknowledgedSequence, 1);
  assert.equal(resumeState.highWatermark, 4);
  assert.equal(resumeState.earliestRetainedSequence, 1);
  assert.equal(resumeState.streamEpoch, 2);
  assert.equal(resumeState.recoveryRequired, false);
  assert.equal(Object.hasOwn(resumeState, "recoveryReason"), false);

  assert.equal(replayComplete.type, "replay_complete");
  assert.equal(replayComplete.protocolVersion, 1);
  assert.equal(replayComplete.highWatermark, resumeState.highWatermark);
  assert.equal(replayComplete.streamEpoch, resumeState.streamEpoch);
  assert.equal(replayComplete.recoveryRequired, false);
});

test("a recovering resume_state carries an explicit reason", () => {
  const plan = planResume(
    planInput({ recoveryReason: RECOVERY_REASON_UPSTREAM_DISCONNECTED }),
  );
  const resumeState = JSON.parse(resumeStateFrame(plan)) as Record<string, unknown>;

  assert.equal(resumeState.recoveryRequired, true);
  assert.equal(resumeState.recoveryReason, RECOVERY_REASON_UPSTREAM_DISCONNECTED);
});

test("the connected handshake carries the protocol identity the Engine requires", () => {
  const frame = JSON.parse(
    connectedFrame({
      feed: "live",
      prices: {},
      marketStates: {
        XAUUSD: {
          marketState: "open",
          source: "BiQuote",
          checkedAt: "2026-12-08T00:00:00.000Z",
        },
      },
      timestamp: "2026-12-08T00:00:00.000Z",
    }),
  ) as Record<string, unknown>;

  assert.equal(frame.type, "connected");
  assert.equal(frame.service, "trustmoney-price-hub");
  assert.equal(frame.provider, "BiQuote");
  assert.equal(frame.protocolVersion, 1);
  assert.equal(frame.feed, "live");
  assert.equal(frame.timestamp, "2026-12-08T00:00:00.000Z");
  assert.deepEqual(frame.marketStates, {
    XAUUSD: {
      marketState: "open",
      source: "BiQuote",
      checkedAt: "2026-12-08T00:00:00.000Z",
    },
  });
});

test("a tick_event is a self-describing Decimal-safe frame", () => {
  const frame = JSON.parse(
    tickEventFrame({
      symbol: "BTCUSD",
      eventId: tickEventId("BTCUSD", 3, 41),
      sequence: 41,
      streamEpoch: 3,
      bid: 91234.55,
      ask: 91240.1,
      mid: 91237.325,
      timestamp: "2026-12-08T00:00:00.500Z",
      receivedAt: "2026-12-08T00:00:00.750Z",
    }),
  ) as Record<string, unknown>;

  assert.equal(frame.type, "tick_event");
  assert.equal(frame.protocolVersion, 1);
  assert.equal(frame.symbol, "BTCUSD");
  assert.equal(frame.eventId, "3:BTCUSD:41");
  assert.equal(frame.sequence, 41);
  assert.equal(frame.streamEpoch, 3);
  assert.equal(frame.bid, 91234.55);
  assert.equal(frame.ask, 91240.1);
  assert.equal(frame.mid, 91237.325);
  assert.equal(frame.source, "BiQuote");
  assert.equal(frame.marketState, "open");
  assert.match(String(frame.timestamp), /Z$/);
  assert.match(String(frame.receivedAt), /Z$/);
});

test("tick identities are unique per symbol, epoch and sequence", () => {
  assert.notEqual(tickEventId("XAUUSD", 1, 1), tickEventId("XAGUSD", 1, 1));
  assert.notEqual(tickEventId("XAUUSD", 1, 1), tickEventId("XAUUSD", 2, 1));
  assert.ok(tickEventId("XAUUSD", 9_999, 9_999_999).length <= 256);
});

test("a resume frame is parsed with every supplied cursor", () => {
  const frame = parseClientFrame(
    JSON.stringify({
      type: "resume",
      protocolVersion: 1,
      cursors: {
        XAUUSD: { sequence: 4, streamEpoch: 2 },
        BTCUSD: { sequence: 0, streamEpoch: 0 },
      },
    }),
  );

  assert.equal(frame.type, "resume");
  assert.deepEqual(
    frame.type === "resume" ? frame.cursors : null,
    {
      XAUUSD: { sequence: 4, streamEpoch: 2 },
      BTCUSD: { sequence: 0, streamEpoch: 0 },
    },
  );
});

test("an ack frame is parsed and validated", () => {
  const frame = parseClientFrame(
    JSON.stringify({
      type: "ack",
      protocolVersion: 1,
      symbol: "US30",
      sequence: 7,
      streamEpoch: 1,
      eventId: "1:US30:7",
    }),
  );

  assert.deepEqual(frame, {
    type: "ack",
    symbol: "US30",
    sequence: 7,
    streamEpoch: 1,
    eventId: "1:US30:7",
  });
});

test("invalid client frames are ignored instead of trusted", () => {
  const cases = [
    "not json",
    "[]",
    JSON.stringify({ type: "resume", protocolVersion: 2, cursors: {} }),
    JSON.stringify({ type: "resume", protocolVersion: 1 }),
    JSON.stringify({
      type: "resume",
      protocolVersion: 1,
      cursors: { XAUUSD: { sequence: -1, streamEpoch: 1 } },
    }),
    JSON.stringify({
      type: "ack",
      protocolVersion: 1,
      symbol: "EURUSD",
      sequence: 1,
      streamEpoch: 1,
      eventId: "x",
    }),
    JSON.stringify({
      type: "ack",
      protocolVersion: 1,
      symbol: "US30",
      sequence: 0,
      streamEpoch: 1,
      eventId: "x",
    }),
    JSON.stringify({ type: "legacy_tick" }),
  ];

  for (const raw of cases) {
    const frame = parseClientFrame(raw);
    assert.equal(frame.type, "ignored", raw);
  }
});

test("control frames are all protocol-versioned", () => {
  for (const raw of [
    resumeRequiredFrame(),
    recoveryRequiredFrame("XAUUSD", RECOVERY_REASON_UPSTREAM_DISCONNECTED),
    protocolErrorFrame("bad_frame"),
    feedStatusFrame("disconnected", "2026-12-08T00:00:00.000Z"),
    marketStateFrame({
      symbol: "XAUUSD",
      marketState: "closed",
      source: "BiQuote",
      checkedAt: "2026-12-08T00:00:00.000Z",
    }),
    ackConfirmedFrame({
      symbol: "XAUUSD",
      sequence: 1,
      streamEpoch: 1,
      eventId: "1:XAUUSD:1",
    }),
  ]) {
    const frame = JSON.parse(raw) as Record<string, unknown>;
    assert.equal(frame.protocolVersion, 1, raw);
  }
});
