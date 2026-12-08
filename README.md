# trustmoney-price-feed

TrustMoney real-time price distribution service.

The Worker is the only price path between BiQuote and the Python Engine:

```text
BiQuote SignalR (wss://biquote.io/hubs/tick)
  └─ BiQuote REST GET https://biquote.io/api/{symbol}   (authoritative market state)
       └─ Cloudflare Price Worker / Durable Object `PriceHub`
            └─ Engine WebSocket client (protocol v1, ACK + resume + replay)
```

Supported symbols: `XAUUSD`, `XAGUSD`, `BTCUSD`, `ETHUSD`, `UKOIL`, `USOIL`,
`US30`.

## Protocol v1 (Engine ⇄ Worker)

Wire contract: [`trustmoney_engine_v3/docs/ENGINE_PRICE_FEED_PROTOCOL_V1.md`](https://github.com/heydarlouam/trustmoney_engine_v3/blob/main/docs/ENGINE_PRICE_FEED_PROTOCOL_V1.md)
and [`trustmoney_engine_v3/docs/INTEGRATION_CONTRACT_V1.md`](https://github.com/heydarlouam/trustmoney_engine_v3/blob/main/docs/INTEGRATION_CONTRACT_V1.md).
`src/protocol.ts` is the single implementation of that contract in this
repository; `tests/protocol.test.ts` pins every frame shape.

### Authentication and handshake

- `GET /ws` requires `Authorization: Bearer <PRICE_FEED_TOKEN>`. The token must
  be at least 32 characters. A missing/short configuration is answered with
  HTTP 503 and no socket is upgraded; a wrong token is HTTP 401. The Worker
  never opens an unauthenticated trading-consumer stream.
- The first frame is a `connected` snapshot:
  `{ type, service: "trustmoney-price-hub", provider: "BiQuote", protocolVersion: 1, feed, prices, marketStates, timestamp }`.
  `feed` is always explicit; the Engine rejects a handshake without it.
- `prices` is the retained last quote per symbol. Only entries with
  `marketState: "closed"` are usable by the Engine, and only as valuation
  marks — never as executable prices.

### Durable journal, sequence, epoch

Every accepted live tick is appended to the Durable Object SQLite journal
**before** it is sent:

| Table | Meaning |
|---|---|
| `price_tick_journal` | `(symbol, sequence)` → exact wire frame, `event_id`, `stream_epoch` |
| `price_tick_cursor` | `next_sequence`, `acknowledged_sequence`, `stream_epoch` per symbol |
| `price_tick_recovery` | terminal per-symbol continuity marker and reason |
| `price_stream_epoch` | the current upstream stream epoch |

- `sequence` is contiguous per symbol and starts at exactly **1**; the append
  and its cursor increment commit in one synchronous transaction.
- `streamEpoch` starts at 1 and increments on every new upstream SignalR
  session; sequences continue across the epoch change, so continuity stays
  provable.
- `eventId` is `${streamEpoch}:${symbol}:${sequence}` — stable, ≤ 256 chars.
- Retention is bounded (5 000 unacknowledged events per symbol). Exceeding it
  blocks the symbol with `unacknowledged_retention_limit_reached` instead of
  delivering a gap.

### Delivery messages

```json
{"type":"tick_event","protocolVersion":1,"eventId":"2:XAUUSD:41","sequence":41,
 "streamEpoch":2,"symbol":"XAUUSD","bid":2650.1,"ask":2650.5,"mid":2650.3,
 "timestamp":"2026-12-08T10:00:00.500Z","receivedAt":"2026-12-08T10:00:00.750Z",
 "source":"BiQuote","marketState":"open"}
```

```json
{"type":"market_state","protocolVersion":1,"symbol":"XAUUSD","marketState":"closed",
 "source":"BiQuote","checkedAt":"2026-12-08T10:00:00.000Z"}
```

```json
{"type":"feed_status","protocolVersion":1,"feed":"disconnected","timestamp":"2026-12-08T10:00:00.000Z"}
```

`marketState` is `open`, `closed` or `unknown`. `unknown` means the REST read
failed for that symbol; it is never converted into `closed`. The Engine must
fail closed for execution on `unknown`.

### Resume, replay and ACK

The Engine sends, after each handshake or `resume_required`:

```json
{"type":"resume","protocolVersion":1,
 "cursors":{"XAUUSD":{"sequence":40,"streamEpoch":2}, "...":{"sequence":0,"streamEpoch":0}}}
```

For each of the seven symbols the Worker answers with `resume_state` →
retained `tick_event` frames → `replay_complete`:

```json
{"type":"resume_state","protocolVersion":1,"symbol":"XAUUSD",
 "acknowledgedSequence":40,"highWatermark":48,"earliestRetainedSequence":41,
 "streamEpoch":2,"recoveryRequired":false}
{"type":"replay_complete","protocolVersion":1,"symbol":"XAUUSD",
 "highWatermark":48,"streamEpoch":2,"recoveryRequired":false}
```

- `acknowledgedSequence` is `min(engineSequence, highWatermark)`; it is never
  announced ahead of the watermark.
- `replay_complete` echoes the exact `highWatermark`/`streamEpoch` from
  `resume_state`; the Engine rejects a mismatch.
- The Worker sends live ticks to a socket only after its full resume has been
  answered. Nothing is lost meanwhile: the journal is the source of truth.
- The Engine ACKs each durable append with
  `{"type":"ack","protocolVersion":1,"symbol","sequence","streamEpoch","eventId"}`.
  A matching ACK advances `acknowledged_sequence`, prunes the acknowledged
  prefix and is confirmed with `ack_confirmed`. An ACK whose identity does not
  match a retained row changes nothing.
- `resume_required` is broadcast whenever a new upstream session starts or a
  Durable Object hibernation lost in-memory socket state, so the Engine
  re-resumes instead of the Worker guessing what was authorized.

### Fail-closed recovery

A tick that was never received cannot be invented. Therefore:

- A live upstream session that is **lost** (`live`/`subscribed` → any unhealthy
  state) marks every symbol with journal history as
  `recoveryRequired: true` with reason `upstream_feed_disconnected`, broadcasts
  `recovery_required` for it, and stops advancing that symbol's sequence.
  Symbols without history are untouched.
- The Engine reports those symbols as requiring recovery, and it will reject a
  `tick_event` for such a symbol, so continuing to send one would tear the
  connection down. Fail closed is the only correct behaviour here.
- A cold start (deploy, eviction, hibernation) is **not** a gap: the journal is
  durable and contiguous, so a restart does not mark recovery.
- The operational exit is `POST /admin/clear-recovery` with the `x-test-token`
  header after an operator has verified the gap (or explicitly accepted it).
  It clears the markers and broadcasts `resume_required`; the next resume
  reports `recoveryRequired: false`, replays the retained window, and the
  Engine's own recovery handoff clears its per-symbol marker.
- `resume_state` also reports `recoveryRequired: true` when continuity cannot be
  proven even without a marker: retention gap, Worker journal behind the Engine
  cursor, or Engine stream epoch ahead of the Worker epoch.

Runbook: [`docs/OPERATIONS.md`](docs/OPERATIONS.md).

## Upstream market-state authority

Market open/closed status is **not inferred from tick age**. The Durable Object
polls `GET https://biquote.io/api/{symbol}` for each symbol and consumes its
`marketState` field. A per-symbol failure is isolated as `unknown`.

Refreshes run only while the upstream SignalR session is `subscribed` or
`live`; while it is connecting, handshaking, disconnected or errored, every
symbol is invalidated to `unknown` and no market-state event is emitted. A
reconnect refreshes all seven states immediately instead of waiting for the
next alarm. A SignalR tick is accepted only when the feed is healthy **and**
the authoritative REST state for that symbol is `open`; a tick can never reopen
a symbol reported `closed`/`unknown`. A fresh accepted tick moves the feed to
`live`.

## Endpoints

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/health` | none | feed, protocol version, epoch, journal and market-state snapshot |
| `GET` | `/ws` | `Authorization: Bearer <PRICE_FEED_TOKEN>` | protocol-v1 downstream stream |
| `POST` | `/admin/test-disconnect` | `x-test-token` | controlled upstream reconnect test |
| `POST` | `/admin/clear-recovery` | `x-test-token` | clear per-symbol recovery markers, force resume |

## Local development

```bash
npm install
cp .dev.vars.example .dev.vars   # set real development values locally only
npm run dev
```

Checks (the same two commands CI runs):

```bash
npm run typecheck
npm test
```

`PRICE_FEED_TOKEN` and `TEST_TOKEN` are secrets: set them with
`wrangler secret put` (or `.dev.vars` locally). They are never committed, never
logged, and never echoed by `/health`.

## Deployment order

1. `wrangler secret put PRICE_FEED_TOKEN` (≥ 32 chars, equal to the Engine's
   `TM_PRICE_FEED_TOKEN`).
2. `npm run typecheck && npm test && npx wrangler deploy --dry-run`.
3. `wrangler deploy`.
4. Verify `/health`: `protocolVersion: 1`, `feed: subscribed|live`, seven
   symbols.
5. Start the Engine with `TM_PRICE_FEED_TOKEN` and `TM_PRICE_FEED_WS_URL`; it
   must reach `is_protocol_ready` (resume + replay for all seven symbols).
6. Run the end-to-end acceptance in
   [`docs/OPERATIONS.md`](docs/OPERATIONS.md#5-acceptance-test-plan).

The Engine and the Worker must be deployed as a compatible pair: the Engine's
protocol-v1 client rejects a Worker that does not announce
`protocolVersion: 1`.
