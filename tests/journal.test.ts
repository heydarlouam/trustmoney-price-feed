import assert from "node:assert/strict";
import test from "node:test";
import { DatabaseSync } from "node:sqlite";

import {
  TickJournal,
  type SqlExec,
  type TransactionRunner,
} from "../src/journal.ts";
import {
  RECOVERY_REASON_UPSTREAM_DISCONNECTED,
  planResume,
  tickEventId,
} from "../src/protocol.ts";

function createJournal(maxUnacknowledgedPerSymbol = 5_000): TickJournal {
  const db = new DatabaseSync(":memory:");
  const sql: SqlExec = (query, ...bindings) => {
    const rows = db.prepare(query).all(...(bindings as never[]));
    return { toArray: () => rows as Record<string, unknown>[] };
  };
  const transaction: TransactionRunner = (closure) => {
    db.exec("BEGIN");
    try {
      const result = closure();
      db.exec("COMMIT");
      return result;
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  };
  return new TickJournal(sql, transaction, maxUnacknowledgedPerSymbol);
}

function appendTick(journal: TickJournal, symbol: string): {
  sequence: number;
  streamEpoch: number;
  eventId: string;
} {
  const result = journal.append({
    symbol,
    build: (sequence, streamEpoch) => {
      const eventId = tickEventId(symbol, streamEpoch, sequence);
      return { eventId, frame: `frame:${symbol}:${streamEpoch}:${sequence}` };
    },
  });
  assert.ok(result !== null, "append must fit inside the retention window");
  return result;
}

test("pruning acknowledged rows never lowers the high watermark", () => {
  const journal = createJournal();
  const symbol = "XAUUSD";

  const ticks = [1, 2, 3].map(() => appendTick(journal, symbol));
  assert.equal(journal.highWatermark(symbol), 3);

  assert.equal(
    journal.recordAck(symbol, 3, ticks[2]!.streamEpoch, ticks[2]!.eventId),
    true,
  );

  // Every retained row is gone, but the sequence budget is not.
  assert.equal(journal.retainedFrames(symbol, 1, 3).length, 0);
  assert.equal(journal.highWatermark(symbol), 3);
  assert.equal(journal.hasHistory(symbol), true);
  assert.equal(journal.earliestRetained(symbol), 4);
  assert.equal(journal.unacknowledgedCount(symbol), 0);
  assert.equal(journal.snapshot()[symbol]?.highWatermark, 3);
});

test("a resume after a full prune is not mistaken for an Engine ahead of the journal", () => {
  const journal = createJournal();
  const symbol = "XAUUSD";
  const ticks = [1, 2, 3].map(() => appendTick(journal, symbol));
  journal.recordAck(symbol, 3, ticks[2]!.streamEpoch, ticks[2]!.eventId);

  const plan = planResume({
    symbol,
    cursor: { sequence: 3, streamEpoch: ticks[2]!.streamEpoch },
    highWatermark: journal.highWatermark(symbol),
    earliestRetainedSequence: journal.earliestRetained(symbol),
    streamEpoch: journal.currentEpoch(),
    recoveryReason: journal.recoveryReason(symbol),
  });

  assert.equal(plan.recoveryRequired, false);
  assert.equal(plan.recoveryReason, null);
  assert.equal(plan.highWatermark, 3);
  assert.equal(plan.replayFrom, 4);
  assert.equal(plan.replayTo, 3);
});

test("a symbol that ever delivered ticks reports history after its rows are pruned", () => {
  const journal = createJournal();
  const symbol = "BTCUSD";
  const tick = appendTick(journal, symbol);
  journal.recordAck(symbol, tick.sequence, tick.streamEpoch, tick.eventId);

  // This is the guard `markUpstreamDiscontinuity` relies on: a lost upstream
  // session can only hide ticks when the symbol already delivered some.
  assert.equal(journal.hasHistory(symbol), true);
  journal.markRecovery(symbol, RECOVERY_REASON_UPSTREAM_DISCONNECTED);
  assert.equal(journal.recoveryReason(symbol), RECOVERY_REASON_UPSTREAM_DISCONNECTED);

  const plan = planResume({
    symbol,
    cursor: { sequence: tick.sequence, streamEpoch: tick.streamEpoch },
    highWatermark: journal.highWatermark(symbol),
    earliestRetainedSequence: journal.earliestRetained(symbol),
    streamEpoch: journal.currentEpoch(),
    recoveryReason: journal.recoveryReason(symbol),
  });
  assert.equal(plan.recoveryRequired, true);
  assert.equal(plan.recoveryReason, RECOVERY_REASON_UPSTREAM_DISCONNECTED);
});

test("a never-used symbol has no history", () => {
  const journal = createJournal();
  assert.equal(journal.hasHistory("US30"), false);
  assert.equal(journal.highWatermark("US30"), 0);
});

test("an ACK with a wrong event identity or epoch prunes nothing", () => {
  const journal = createJournal();
  const symbol = "XAGUSD";
  const tick = appendTick(journal, symbol);

  assert.equal(journal.recordAck(symbol, tick.sequence, tick.streamEpoch, "other"), false);
  assert.equal(
    journal.recordAck(symbol, tick.sequence, tick.streamEpoch + 1, tick.eventId),
    false,
  );
  assert.equal(journal.cursor(symbol).acknowledgedSequence, 0);
  assert.equal(journal.retainedFrames(symbol, 1, tick.sequence).length, 1);

  assert.equal(
    journal.recordAck(symbol, tick.sequence, tick.streamEpoch, tick.eventId),
    true,
  );
  assert.equal(journal.cursor(symbol).acknowledgedSequence, tick.sequence);
});

test("exhausting the unacknowledged window refuses the append instead of opening a gap", () => {
  const journal = createJournal(2);
  const symbol = "USOIL";
  appendTick(journal, symbol);
  appendTick(journal, symbol);

  const blocked = journal.append({
    symbol,
    build: (sequence, streamEpoch) => ({
      eventId: tickEventId(symbol, streamEpoch, sequence),
      frame: `frame:${sequence}`,
    }),
  });

  assert.equal(blocked, null);
  assert.equal(journal.highWatermark(symbol), 2);
  assert.equal(journal.cursor(symbol).nextSequence, 3);
});

test("a new upstream session bumps the epoch announced by later frames", () => {
  const journal = createJournal();
  const symbol = "UKOIL";
  const first = appendTick(journal, symbol);
  const nextEpoch = journal.beginStream();
  const second = appendTick(journal, symbol);

  assert.equal(nextEpoch, first.streamEpoch + 1);
  assert.equal(second.streamEpoch, nextEpoch);
  assert.equal(journal.highWatermark(symbol), 2);
});
