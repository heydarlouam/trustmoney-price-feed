import assert from "node:assert/strict";
import test from "node:test";

import { parseBiQuoteMarketState } from "../src/market_state.ts";

const checkedAt = "2026-12-06T15:00:00.000Z";

test("closed market returns an authoritative state and valuation-only quote", () => {
  const result = parseBiQuoteMarketState(
    {
      marketState: "closed",
      bid: 1990,
      ask: 1990.5,
      mid: 1990.25,
      timestamp: "2026-12-06T14:59:00.000Z",
    },
    "XAUUSD",
    checkedAt,
  );

  assert.equal(result.marketState, "closed");
  assert.deepEqual(result.valuationQuote, {
    type: "tick",
    symbol: "XAUUSD",
    bid: 1990,
    ask: 1990.5,
    mid: 1990.25,
    timestamp: "2026-12-06T14:59:00.000Z",
    receivedAt: checkedAt,
    source: "BiQuote",
    marketState: "closed",
  });
});

test("open market state never manufactures a cached valuation quote", () => {
  const result = parseBiQuoteMarketState(
    {
      marketState: "open",
      bid: 1990,
      ask: 1990.5,
      mid: 1990.25,
      timestamp: "2026-12-06T14:59:00.000Z",
    },
    "XAUUSD",
    checkedAt,
  );

  assert.equal(result.marketState, "open");
  assert.equal(result.valuationQuote, null);
});

test("closed market without a valid last quote still reports closed", () => {
  const result = parseBiQuoteMarketState(
    { marketState: "closed", bid: 0, ask: 0, timestamp: "invalid" },
    "BTCUSD",
    checkedAt,
  );

  assert.equal(result.marketState, "closed");
  assert.equal(result.valuationQuote, null);
});

test("invalid market state is rejected instead of inferred", () => {
  assert.throws(
    () =>
      parseBiQuoteMarketState(
        { marketState: "unknown", bid: 1, ask: 2, timestamp: checkedAt },
        "US30",
        checkedAt,
      ),
    /biquote_market_state_payload_invalid/,
  );
});

test("invalid bid/ask spread does not create a valuation quote", () => {
  const result = parseBiQuoteMarketState(
    {
      marketState: "closed",
      bid: 2001,
      ask: 2000,
      timestamp: checkedAt,
    },
    "XAUUSD",
    checkedAt,
  );

  assert.equal(result.valuationQuote, null);
});
