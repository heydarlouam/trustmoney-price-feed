export type FeedStatus =
  | "connecting"
  | "handshaking"
  | "subscribed"
  | "live"
  | "disconnected"
  | "error";

export type MarketState = "open" | "closed" | "unknown";

export function isHealthyFeedStatus(status: FeedStatus): boolean {
  return status === "subscribed" || status === "live";
}

export function effectiveMarketState(
  feedStatus: FeedStatus,
  marketState: MarketState,
): MarketState {
  return isHealthyFeedStatus(feedStatus) ? marketState : "unknown";
}

export function canAcceptLiveTick(
  feedStatus: FeedStatus,
  marketState: MarketState | undefined,
): boolean {
  return isHealthyFeedStatus(feedStatus) && marketState === "open";
}

export function feedStatusMessage(
  status: FeedStatus,
  timestamp: string,
): { type: "feed_status"; feed: FeedStatus; timestamp: string } {
  return { type: "feed_status", feed: status, timestamp };
}
