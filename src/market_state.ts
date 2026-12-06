export type MarketState = "open" | "closed" | "unknown";

export interface ValuationQuote {
  type: "tick";
  symbol: string;
  bid: number;
  ask: number;
  mid: number;
  timestamp: string;
  receivedAt: string;
  source: "BiQuote";
  marketState: "closed";
}

export interface BiQuoteMarketStateResult {
  symbol: string;
  marketState: "open" | "closed";
  valuationQuote: ValuationQuote | null;
}

/** Parse BiQuote's authoritative REST market-state response for one symbol. */
export function parseBiQuoteMarketState(
  payload: unknown,
  symbol: string,
  checkedAt: string,
): BiQuoteMarketStateResult {
  if (!payload || typeof payload !== "object") {
    throw new Error("biquote_market_state_payload_invalid");
  }

  const record = payload as Record<string, unknown>;
  if (record.marketState !== "open" && record.marketState !== "closed") {
    throw new Error("biquote_market_state_payload_invalid");
  }

  const bid = Number(record.bid);
  const ask = Number(record.ask);
  const mid = Number(record.mid);
  const timestamp = typeof record.timestamp === "string" ? record.timestamp : "";
  const parsedTimestamp = Date.parse(timestamp);
  const validQuote =
    record.marketState === "closed" &&
    Number.isFinite(bid) &&
    bid > 0 &&
    Number.isFinite(ask) &&
    ask >= bid &&
    Number.isFinite(parsedTimestamp);

  const valuationQuote: ValuationQuote | null = validQuote
    ? {
        type: "tick",
        symbol,
        bid,
        ask,
        mid:
          Number.isFinite(mid) && mid >= bid && mid <= ask
            ? mid
            : (bid + ask) / 2,
        timestamp,
        receivedAt: checkedAt,
        source: "BiQuote",
        marketState: "closed",
      }
    : null;

  return {
    symbol,
    marketState: record.marketState,
    valuationQuote,
  };
}
