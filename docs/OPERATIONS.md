# Price Worker — operations and acceptance

The Worker distributes current BiQuote prices only. It does not persist price
history, tick events, ACKs, latest-price snapshots, or market-state snapshots.
The Engine's SQLite database is the durable source cursor and operational
record; the Worker is a live transport and in-memory cache.

## 1. Health

```bash
curl -s "$WORKER/health" | jq
```

Expected fields:

- `status: "ok"` means the Worker handler is responding.
- `deliveryMode: "memory_only"` confirms no price journal or snapshot storage
  is used.
- `feed: "subscribed"|"live"` means the BiQuote SignalR session is healthy.
- `symbols: 7` means the in-memory latest-price cache has a quote for all
  supported symbols.
- `marketStates` contains all seven symbols; values are feed-gated.
- `clients: 1` is the expected single Engine consumer.

A successful `/health` response alone does not mean the feed is ready. Verify
that all seven quotes are fresh and the Engine `/ready` endpoint reports
protocol readiness.

## 2. Delivery and reconnect semantics

The protocol remains v1. The Engine sends its durable per-symbol
`{sequence, streamEpoch}` cursors in `resume`. The Worker:

1. starts a new in-memory stream epoch greater than the Engine's reported epoch;
2. rebases each in-memory sequence counter to the Engine's durable sequence;
3. sends `resume_state` and `replay_complete` with that exact cursor watermark;
4. sends subsequent live ticks as `tick_event` frames;
5. treats Engine ACKs as delivery receipts only; no ACK state is written.

For backpressure, the Worker keeps at most one unacknowledged event per symbol.
Newer ticks received while that event is being committed are coalesced to the
latest quote in memory and sent after the matching ACK. This bounds memory and
prevents an unbounded WebSocket send queue without persisting price history.

There is intentionally no replay window. A tick that the Engine did not durably
accept is not part of its cursor and is not considered delivered. On reconnect,
the next sequence is derived from the Engine's last committed cursor. The Engine
must remain fail-closed until it has received fresh quotes for all seven
symbols.

The Worker supports one authoritative Engine WebSocket session. A new
authenticated session replaces an older one so two independent cursors cannot
compete for the same in-memory sequence counters.

## 3. Price and market-state behavior

- BiQuote SignalR supplies live ticks.
- BiQuote REST is authoritative for open/closed market state.
- Market states are refreshed every 15 seconds while the upstream connection is
  healthy.
- No tick is emitted unless its symbol is currently confirmed open.
- On upstream disconnect, all symbols become `unknown`; the Engine must not
  trade from stale prices.
- The Worker reconnects with capped exponential backoff. If the Durable Object
  is evicted or restarted, the Engine reconnects and the Worker rebuilds its
  cache from fresh BiQuote data.

## 4. Operations endpoints

- `GET /health`: operational status and in-memory symbol coverage.
- `GET /ws`: authenticated Engine WebSocket endpoint.
- `POST /admin/test-disconnect`: controlled upstream reconnect test; requires
  `x-test-token`.
- `POST /admin/clear-recovery`: retired; returns HTTP 410 because there is no
  durable Worker recovery journal.

## 5. Acceptance

### Unit and static checks

```bash
npm test
npm run typecheck
npx wrangler deploy --dry-run
```

### Live staging checks

1. `/health` returns HTTP 200 and `deliveryMode: "memory_only"`.
2. `feed` reaches `subscribed` or `live`.
3. All seven symbols receive fresh quotes.
4. Engine `/ready` reaches `ready: true` and `protocol_ready: true`.
5. Restart the Engine: it reconnects, resumes from its SQLite cursors, and
   receives new ticks without sequence or epoch errors.
6. Restart/redeploy the Worker: it rebuilds prices from BiQuote; the Engine
   reconnects and waits for fresh quotes before becoming ready.
7. Run `POST /admin/test-disconnect`; all symbols become unknown during the
   outage, then return to fresh/open or closed states after reconnect.

No Supabase price tables, Cloudflare price-history storage, or Durable Object
price journal are part of this design.
