/**
 * Emit one of every downstream protocol-v1 frame from the Worker's real frame
 * builders, for validation by the Engine's real parser.
 *
 *   node --experimental-strip-types conformance/emit_frames.ts frames.json
 *   python ../trustmoney_engine_v3/conformance/check_engine.py frames.json
 */
import { writeFileSync } from "node:fs";

import {
  PROTOCOL_PROVIDER,
  ackConfirmedFrame,
  connectedFrame,
  feedStatusFrame,
  marketStateFrame,
  memoryResumePlan,
  planResume,
  recoveryRequiredFrame,
  replayCompleteFrame,
  resumeRequiredFrame,
  resumeStateFrame,
  tickEventFrame,
  tickEventId,
} from "../src/protocol.ts";

const now = new Date("2026-12-08T10:00:00.000Z").toISOString();

const plan = planResume({
  symbol: "XAUUSD",
  cursor: { sequence: 0, streamEpoch: 0 },
  highWatermark: 1,
  earliestRetainedSequence: 1,
  streamEpoch: 1,
  recoveryReason: null,
});

const memoryPlan = memoryResumePlan(
  "XAUUSD",
  { sequence: 0, streamEpoch: 0 },
  1,
);

const frames = {
  connected: connectedFrame({
    feed: "live",
    prices: {
      XAUUSD: {
        type: "tick",
        symbol: "XAUUSD",
        bid: 2650.1,
        ask: 2650.5,
        mid: 2650.3,
        timestamp: now,
        receivedAt: now,
        source: PROTOCOL_PROVIDER,
        marketState: "open",
      },
      BTCUSD: {
        type: "tick",
        symbol: "BTCUSD",
        bid: 91234.5,
        ask: 91240.1,
        mid: 91237.3,
        timestamp: now,
        receivedAt: now,
        source: PROTOCOL_PROVIDER,
        marketState: "closed",
      },
    },
    marketStates: {
      XAUUSD: { marketState: "open", source: PROTOCOL_PROVIDER, checkedAt: now },
      BTCUSD: { marketState: "closed", source: PROTOCOL_PROVIDER, checkedAt: now },
    },
    timestamp: now,
  }),
  resume_state: resumeStateFrame(plan),
  memory_resume_state: resumeStateFrame(memoryPlan),
  memory_replay_complete: replayCompleteFrame(memoryPlan),
  tick_event: tickEventFrame({
    symbol: "XAUUSD",
    eventId: tickEventId("XAUUSD", 1, 1),
    sequence: 1,
    streamEpoch: 1,
    bid: 2650.1,
    ask: 2650.5,
    mid: 2650.3,
    timestamp: now,
    receivedAt: now,
  }),
  replay_complete: replayCompleteFrame(plan),
  market_state: marketStateFrame({
    symbol: "BTCUSD",
    marketState: "closed",
    source: PROTOCOL_PROVIDER,
    checkedAt: now,
  }),
  feed_status: feedStatusFrame("disconnected", now),
  recovery_required: recoveryRequiredFrame("XAGUSD", "upstream_feed_disconnected"),
  resume_required: resumeRequiredFrame(),
  ack_confirmed: ackConfirmedFrame({
    symbol: "XAUUSD",
    sequence: 1,
    streamEpoch: 1,
    eventId: "1:XAUUSD:1",
  }),
};

writeFileSync(process.argv[2] ?? "frames.json", JSON.stringify(frames, null, 2));
console.log("frames written:", Object.keys(frames).join(", "));
