import assert from "node:assert/strict";
import test from "node:test";

import {
  canAcceptLiveTick,
  effectiveMarketState,
  feedStatusMessage,
  isHealthyFeedStatus,
  type FeedStatus,
} from "../src/feed_status.ts";

const unhealthy: FeedStatus[] = [
  "connecting",
  "handshaking",
  "disconnected",
  "error",
];

test("only subscribed and live states are healthy upstream sessions", () => {
  assert.equal(isHealthyFeedStatus("subscribed"), true);
  assert.equal(isHealthyFeedStatus("live"), true);
  for (const status of unhealthy) {
    assert.equal(isHealthyFeedStatus(status), false);
  }
});

test("unhealthy upstream sessions expose every market as unknown", () => {
  for (const status of unhealthy) {
    assert.equal(effectiveMarketState(status, "closed"), "unknown");
    assert.equal(effectiveMarketState(status, "open"), "unknown");
    assert.equal(effectiveMarketState(status, "unknown"), "unknown");
  }
});

test("healthy upstream sessions preserve authoritative per-symbol state", () => {
  for (const status of ["subscribed", "live"] as const) {
    assert.equal(effectiveMarketState(status, "closed"), "closed");
    assert.equal(effectiveMarketState(status, "open"), "open");
    assert.equal(effectiveMarketState(status, "unknown"), "unknown");
  }
});

test("feed status event has the Engine contract shape", () => {
  assert.deepEqual(
    feedStatusMessage("disconnected", "2026-12-06T16:00:00.000Z"),
    {
      type: "feed_status",
      feed: "disconnected",
      timestamp: "2026-12-06T16:00:00.000Z",
    },
  );
});


test("live ticks require a healthy feed and authoritative open market state", () => {
  assert.equal(canAcceptLiveTick("subscribed", "open"), true);
  assert.equal(canAcceptLiveTick("live", "open"), true);
  for (const status of ["connecting", "handshaking", "disconnected", "error"] as const) {
    assert.equal(canAcceptLiveTick(status, "open"), false);
  }
  assert.equal(canAcceptLiveTick("live", "closed"), false);
  assert.equal(canAcceptLiveTick("subscribed", "unknown"), false);
  assert.equal(canAcceptLiveTick("live", undefined), false);
});
