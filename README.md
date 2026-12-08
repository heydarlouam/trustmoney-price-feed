# trustmoney-price-feed

TrustMoney real-time price distribution service. The Worker streams current
BiQuote prices to the Python Engine; it is not a price-history store.

```text
BiQuote SignalR + REST
        |
        v
Cloudflare Worker / Durable Object PriceHub
        |
        | authenticated WebSocket, protocol v1
        v
TrustMoney Python Engine
        |
        +-- durable tick acceptance and source cursor in Engine SQLite
```

Supported symbols: `XAUUSD`, `XAGUSD`, `BTCUSD`, `ETHUSD`, `UKOIL`,
`USOIL`, `US30`.

## Storage and delivery model

The Worker is deliberately memory-only for price data. It does not write
Durable Object SQLite rows, KV, or other persistent storage for:

- live tick history or replay journals;
- ACK cursors;
- latest-price snapshots;
- market-state snapshots.

The Worker keeps only the latest quote per symbol, the current market state,
the stream epoch, and bounded in-flight delivery state in memory. The Engine's
SQLite database is the durable source cursor and acceptance record.

The Worker supports one authoritative Engine WebSocket session. It keeps at
most one unacknowledged event per symbol. While Engine SQLite commits that
event, newer market ticks are coalesced to the latest quote in memory. After
the matching ACK, the latest queued quote is sent. This bounds memory and
prevents an unbounded downstream send queue.

On every authenticated resume:

1. the Engine sends its durable per-symbol `{sequence, streamEpoch}` cursors;
2. the Worker chooses a stream epoch greater than the Engine's reported epoch;
3. the Worker rebases its in-memory sequence counters to the Engine's committed
   sequence values;
4. the Worker sends `resume_state` and `replay_complete` with an empty replay
   window;
5. new live ticks are sent as `tick_event` frames and persisted by the Engine
   before its ACK is returned.

There is no Worker-side replay history. A tick that the Engine did not durably
accept is not part of its committed cursor. On reconnect, the Worker starts
from that cursor and sends fresh live ticks. If the Worker is evicted or
restarted, its cache is rebuilt from BiQuote; the Engine must remain not-ready
until fresh prices arrive for all seven symbols.

## Protocol v1

The wire contract remains compatible with
[`trustmoney_engine_v3`](https://github.com/heydarlouam/trustmoney_engine_v3).
`src/protocol.ts` defines the frames.

### Authentication and handshake

- `GET /ws` requires `Authorization: Bearer <PRICE_FEED_TOKEN>`.
- The token must be at least 32 characters. Missing/short configuration returns
  HTTP 503; an incorrect token returns HTTP 401.
- The first frame is a `connected` snapshot containing service, provider,
  protocol version, feed status, in-memory prices, market states, and timestamp.
- Only one Engine session is active. A new authenticated connection replaces
  the previous session.

### Live delivery

A live quote is delivered as:

```json
{
  "type": "tick_event",
  "protocolVersion": 1,
  "eventId": "1700000000000:XAUUSD:41",
  "sequence": 41,
  "streamEpoch": 1700000000000,
  "symbol": "XAUUSD",
  "bid": 2650.1,
  "ask": 2650.5,
  "mid": 2650.3,
  "timestamp": "2026-12-08T10:00:00.500Z",
  "receivedAt": "2026-12-08T10:00:00.750Z",
  "source": "BiQuote",
  "marketState": "open"
}
```

The Engine ACKs only after its durable append succeeds. The Worker validates
that ACK against the one in-flight event and confirms it with
`ack_confirmed`. ACK state is never persisted by the Worker.

### Resume

The Engine sends a `resume` frame with all seven durable source cursors. For
each symbol the Worker responds with:

- `resume_state`: `acknowledgedSequence` and `highWatermark` equal the
  Engine's committed sequence; `earliestRetainedSequence` is one greater;
- `replay_complete`: echoes the exact watermark and stream epoch.

No retained tick frames are sent. After all seven symbols are resumed, live
`tick_event` frames are delivered.

## Market-state authority

Market open/closed status is not inferred from tick age.

- BiQuote SignalR supplies live ticks.
- BiQuote REST `GET https://biquote.io/api/{symbol}` is authoritative for
  market state.
- The Worker refreshes market state every 15 seconds while SignalR is healthy.
- A tick is accepted only when the feed is healthy and the REST state is
  `open`.
- A REST failure becomes `unknown`, never `closed`.
- On upstream disconnect, all symbols become `unknown`; the Engine must not
  trade from stale prices.
- When the upstream feed reconnects, the Engine resumes and readiness returns
  only after fresh prices arrive.

## Endpoints

| Method | Path | Auth | Purpose |
|---|---|---|---|
| GET | `/health` | none | feed, client, symbol coverage, and delivery mode |
| GET | `/ws` | Bearer `PRICE_FEED_TOKEN` | authenticated Engine WebSocket |
| POST | `/admin/test-disconnect` | `x-test-token` | controlled upstream reconnect test |
| POST | `/admin/clear-recovery` | none | retired; returns HTTP 410 |

A healthy `/health` response proves only that the handler responds. It does not
prove all seven symbols are fresh or that the Engine is ready.

## Configuration

Cloudflare bindings:

- Durable Object namespace: `PRICE_HUB` → `PriceHub`
- Secret: `PRICE_FEED_TOKEN` (must match Engine `TM_PRICE_FEED_TOKEN`)
- Secret: `TEST_TOKEN` (admin test endpoint only)

Never place the Supabase service-role key in this Worker.

## Local development and checks

```bash
npm install
cp .dev.vars.example .dev.vars
npm test
npm run typecheck
npx wrangler deploy --dry-run
npm run dev
```

Live acceptance is documented in [docs/OPERATIONS.md](docs/OPERATIONS.md).
