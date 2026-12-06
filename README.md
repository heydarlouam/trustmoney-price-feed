# trustmoney-price-feed

TrustMoney real-time price distribution service.

## Upstream market-state authority

Live executable quotes arrive from BiQuote SignalR:

- Hub: `wss://biquote.io/hubs/tick`
- Event: `ReceiveTick`
- Subscription: `Subscribe([symbols])`

Market open/closed status is **not inferred from tick age**. The Durable Object polls the documented BiQuote REST endpoint `GET https://biquote.io/api/{symbol}` for each supported symbol and consumes its `marketState` field. A per-symbol request failure is isolated and reported as `unknown`; it is never converted into `closed` or `open`.

The seven supported symbols are polled independently on the 15-second Durable Object alarm. A new WebSocket connection refreshes the authoritative states before its initial snapshot. The public `/health` endpoint is read-only and does not trigger upstream polling.

## Downstream WebSocket contract

The first frame is a `connected` snapshot:

- `type: "connected"`
- `service: "trustmoney-price-hub"`
- `provider: "BiQuote"`
- `prices`: retained latest quote per symbol (may be a last-known quote)
- `marketStates`: per-symbol `{ marketState, source, checkedAt }`

Market-state transitions use:

```json
{
  "type": "market_state",
  "symbol": "XAUUSD",
  "marketState": "open",
  "source": "BiQuote",
  "checkedAt": "2026-12-06T12:00:00.000Z"
}
```

`marketState` is one of `open`, `closed`, or `unknown`. Consumers must fail closed for execution when state is `unknown`. The `checkedAt` timestamp is the Worker observation time for the authoritative REST response, not a quote timestamp.

Tradable `tick` messages are emitted from live SignalR `ReceiveTick` events. A retained last-known price is valuation context only and must not be treated as a fresh execution quote.

## Upstream feed-session safety

The Worker broadcasts a `feed_status` transition whenever its upstream SignalR
session changes:

```json
{
  "type": "feed_status",
  "feed": "disconnected",
  "timestamp": "2026-12-06T12:00:00.000Z"
}
```

Allowed values are `connecting`, `handshaking`, `subscribed`, `live`,
`disconnected`, and `error`. The Worker emits only transitions, not repeated
heartbeat status messages.

BiQuote REST market-state refreshes are permitted only while the upstream
SignalR session is `subscribed` or `live`. While it is connecting,
handshaking, disconnected, or errored, the Worker invalidates every market
state to `unknown` and does not poll or publish market-state transitions.
After a reconnect reaches `subscribed`, the Worker immediately refreshes all
seven authoritative market states instead of waiting for the next watchdog
alarm. Both the health endpoint and a new connected handshake expose every
symbol as `unknown` while the upstream session is unhealthy. Cached prices
remain available as historical context, never as evidence that the market is
open or closed.

A SignalR tick is accepted only when the upstream feed is healthy and the
latest authoritative REST market state for that symbol is `open`. A tick
cannot reopen a symbol reported `closed` or `unknown`; the first tick after a
REST open-state confirmation is the first tradable tick. A fresh valid tick
moves the feed state to `live`. A reconnect moves through `connecting` →
`handshaking` → `subscribed`, then back to `live` when the first accepted
tick arrives.

## Endpoints

- `GET /health`
- `GET /ws` (WebSocket upgrade)
- `POST /admin/test-disconnect` (requires configured test token)
