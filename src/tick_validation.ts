export interface NormalizedTickFields {
  bid: number;
  ask: number;
  mid: number;
  timestamp: string;
}

export function normalizeTickFields(input: {
  bid: unknown;
  ask: unknown;
  mid: unknown;
  timestamp: unknown;
  receivedAt: string;
}): NormalizedTickFields | null {
  const bid = Number(input.bid);
  const ask = Number(input.ask);
  if (!Number.isFinite(bid) || !Number.isFinite(ask) || bid <= 0 || ask < bid) {
    return null;
  }

  const candidateMid = Number(input.mid);
  const mid = Number.isFinite(candidateMid) && candidateMid >= bid && candidateMid <= ask
    ? candidateMid
    : bid + (ask - bid) / 2;
  if (!Number.isFinite(mid) || mid <= 0) return null;

  const candidateTimestamp = typeof input.timestamp === "string" ? input.timestamp : "";
  const hasTimezone = /(?:Z|[+-]\d{2}:\d{2})$/i.test(candidateTimestamp);
  const timestamp = hasTimezone && Number.isFinite(Date.parse(candidateTimestamp))
    ? candidateTimestamp
    : input.receivedAt;

  return { bid, ask, mid, timestamp };
}
