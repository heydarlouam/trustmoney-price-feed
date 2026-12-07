# trustmoney-price-feed

TrustMoney real-time price distribution service.

## Market-data authority

Live executable quotes arrive from BiQuote SignalR:

- Hub: `wss://biquote.io/hubs/tick`
- Event: `ReceiveTick`
- Subscription: `Subscribe([symbols])`

Market open/closed status is not inferred from Tick age. The Durable Object polls BiQuote's documented REST endpoint `GET https://biquote.io/api/{symbol}` for each supported symbol and consumes its `marketState` field. A per-symbol request failure is isolated and reported as `unknown`; it is never converted into `closed` or `open`.

The seven supported symbols are polled independently on the 15-second Durable Object alarm. A new WebSocket connection refreshes authoritative states before its initial snapshot. A cold `/health` request may start the Durable Object and its upstream connection; it does not bypass the REST market-state authority.

## Authenticated Engine WebSocket

- Endpoint: `GET /ws` (WebSocket upgrade)
- Required header: `Authorization: Bearer <PRICE_FEED_TOKEN>`
- The token must be at least 32 characters and is stored as a Cloudflare secret.
- Missing/short token configuration fails closed with HTTP 503; missing or invalid credentials receive HTTP 401.
- Only one active Engine consumer is supported in this release. A new authenticated connection supersedes the older socket; multi-Engine routing is out of scope.

Configure the secret outside the repository:

```bash
wrangler secret put PRICE_FEED_TOKEN
```

The optional Worker environment variable `MAX_UNACKED_TICKS_PER_SYMBOL` controls the per-symbol unacknowledged journal ceiling. The default is 1,000,000 events. Capacity must be measured in pre-production before changing this default. Never commit tokens or credentials.

## Tick protocol v1

The Worker uses at-least-once delivery. It does not claim exactly-once delivery.

1. The Worker assigns each accepted Tick a unique `eventId`, a per-symbol monotonic `sequence`, and the current persisted upstream `streamEpoch`.
2. The complete Tick event and sequence advancement are committed to Durable Object SQLite in one synchronous transaction.
3. Only after that commit may the Tick be sent to the Engine.
4. The Engine must append the event to its own durable SQLite journal before sending its ACK.
5. The Worker accepts only contiguous ACKs per symbol. Duplicate ACKs are idempotent; skipped ACKs never advance the cursor.
6. On Engine reconnect, the Engine sends a `resume` message with the durable cursor for all seven symbols.
7. The Worker reconciles lost ACKs, captures a per-symbol high-watermark, replays retained events through it, and only then delivers newer live events.
8. A retention gap, storage failure, cursor rollback, or upstream continuity loss sets `RECOVERY_REQUIRED`. Reconnect or a latest-price snapshot never clears it.

### Initial connected snapshot

The first Worker frame is `connected`, including `protocolVersion: 1`, current feed status, market states, latest retained prices, and any recovery-required symbols.

The `connected.prices` snapshot is valuation/UI context only. It is not a Tick event, is not executable, and never advances a source cursor.

### Engine → Worker: resume

The Engine must send one `resume` message containing every supported symbol. First-use symbols send sequence and epoch zero.

```json
{
  "type": "resume",
  "protocolVersion": 1,
  "cursors": {
    "XAUUSD": { "sequence": 1250, "streamEpoch": 4 },
    "XAGUSD": { "sequence": 900, "streamEpoch": 4 },
    "BTCUSD": { "sequence": 0, "streamEpoch": 0 },
    "ETHUSD": { "sequence": 0, "streamEpoch": 0 },
    "UKOIL": { "sequence": 0, "streamEpoch": 0 },
    "USOIL": { "sequence": 0, "streamEpoch": 0 },
    "US30": { "sequence": 0, "streamEpoch": 0 }
  }
}
```

The Worker sends one `resume_state` per symbol with its ACK cursor, replay high-watermark, earliest retained sequence, current epoch, and recovery state.

### Worker → Engine: tick_event

```json
{
  "type": "tick_event",
  "protocolVersion": 1,
  "eventId": "worker-generated-uuid",
  "symbol": "XAUUSD",
  "sequence": 1251,
  "streamEpoch": 5,
  "bid": 2000.1,
  "ask": 2000.3,
  "mid": 2000.2,
  "timestamp": "2026-12-07T00:00:00.000Z",
  "receivedAt": "2026-12-07T00:00:00.120Z",
  "source": "BiQuote",
  "marketState": "open"
}
```

### Engine → Worker: ack

ACK only after the exact event is committed to the Engine's local SQLite Tick journal:

```json
{
  "type": "ack",
  "protocolVersion": 1,
  "symbol": "XAUUSD",
  "sequence": 1251,
  "streamEpoch": 5,
  "eventId": "worker-generated-uuid"
}
```

The Worker replies with `ack_confirmed`. ACK sequence gaps are rejected.

### Worker → Engine: resume_required / replay_complete / recovery_required

If an established Engine WebSocket survives an upstream BiQuote reconnect, the Worker sends `resume_required`. The Engine must resend its durable cursors before further Tick delivery.

`replay_complete` is sent per symbol after the ACK cursor reaches the high-watermark captured at resume. Live events received during replay remain durably queued behind that high-watermark.

`recovery_required` reports a symbol whose continuity cannot be proven. It carries a stable reason code. It is not cleared by reconnect, market-open state, or a latest quote.

## Upstream interruption vs Engine interruption

If the Engine disconnects while BiQuote remains connected, the Worker continues journaling and replays all unacknowledged Ticks after Engine reconnect. This is recoverable.

If the shared BiQuote SignalR session is interrupted, the Worker cannot reconstruct source Ticks it never received. All seven subscribed symbol lanes become `RECOVERY_REQUIRED`. The Worker first replays the accepted contiguous prefix, then reports recovery required and stops accepting new executable Ticks for those lanes. An unclean Durable Object restart during an active upstream session has the same effect. This PR adds no force-clear endpoint; a separately approved recovery procedure is required.

A per-symbol retention ceiling or durable append failure affects only that symbol. The Worker replays its accepted contiguous prefix before reporting recovery required; healthy symbol lanes continue.

## Other messages and market state

Market-state transitions use:

```json
{
  "type": "market_state",
  "symbol": "XAUUSD",
  "marketState": "open",
  "source": "BiQuote",
  "checkedAt": "2026-12-07T00:00:00.000Z"
}
```

`marketState` is one of `open`, `closed`, or `unknown`. Consumers must fail closed for execution when state is `unknown`. The `checkedAt` timestamp is the Worker observation time for the authoritative REST response, not a quote timestamp.

The Worker broadcasts `feed_status` transitions: `connecting`, `handshaking`, `subscribed`, `live`, `disconnected`, and `error`. While the upstream session is unhealthy, market states are invalidated to `unknown` and REST polling is suspended. After reconnect reaches `subscribed`, all seven states are refreshed immediately.

## Endpoints

- `GET /health` — public health, feed, market-state, and recovery status.
- `GET /ws` — authenticated Engine WebSocket upgrade.
- `POST /admin/test-disconnect` — requires the separate `TEST_TOKEN` secret.

## Development and verification

```bash
npm install
npm test
npm run typecheck
npm run dev
```

The current Engine client must be upgraded to protocol v1 and send `Authorization: Bearer` plus `resume`/ACK messages before this Worker version can be deployed with it. Do not deploy this Worker independently of the compatible Engine client.
