# Durable Tick Delivery Protocol

Status: Worker-side protocol and PriceHub wiring implemented on PR #4 (`feat/durable-tick-delivery-protocol`). Engine protocol-v1 integration, live Cloudflare acceptance, and the explicit recovery-clear runbook remain open.

## Guarantees

- At-least-once delivery from the Worker to one Engine consumer; no exactly-once claim.
- Every accepted Tick gets a Worker-generated event ID, a per-symbol monotonic sequence, and the current persisted upstream stream epoch.
- Tick payload and sequence advancement commit to Durable Object SQLite before broadcast.
- Engine ACK is valid only after the Tick is durably appended to Engine SQLite.
- ACK cursors are contiguous and independent per symbol. Duplicate ACKs are idempotent.
- Unacknowledged events survive Engine disconnect and Worker Durable Object restart.
- Reconnect reconciles the Engine's durable cursor, captures a per-symbol high-watermark, replays through it, then switches to ordered live delivery.
- Missing retention, storage failure, malformed upstream frames/quotes, sequence inconsistency, or upstream session interruption sets durable `RECOVERY_REQUIRED`; reconnect or latest quote never clears it. If resume discovers an actual retention/cursor gap, that non-replayable reason overrides an earlier replayable interruption reason.
- One active Engine consumer is supported. Multi-Engine routing/fan-out is out of scope.

## WebSocket messages

All protocol messages carry `protocolVersion: 1`.

### Engine → Worker: resume

The Engine sends the highest source sequence durably appended to its local journal for every supported symbol. A first-use symbol sends sequence and epoch zero.

```json
{
  "type": "resume",
  "protocolVersion": 1,
  "cursors": {
    "XAUUSD": { "sequence": 1250, "streamEpoch": 4 },
    "XAGUSD": { "sequence": 900, "streamEpoch": 4 }
  }
}
```

### Worker → Engine: resume_state

One message per symbol with the Worker ACK cursor, replay high-watermark, earliest retained sequence, current epoch, and recovery state.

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

The existing `connected.prices` snapshot remains valuation/UI context only. It never advances the Tick cursor and is not an executable Tick.

### Engine → Worker: ack

The Engine sends ACK only after the exact event is committed to its local SQLite Tick journal.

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

An ACK may advance only by one sequence. An ACK that skips a sequence is rejected. Duplicate ACKs at or below the persisted cursor do not advance state.

### Worker → Engine: resume_required

If an established Engine WebSocket survives a BiQuote upstream-session reconnect, the Worker resets that socket's resume state and sends:

```json
{
  "type": "resume_required",
  "protocolVersion": 1,
  "reason": "upstream_session_reconnected"
}
```

The Engine must resend its current durable per-symbol cursors. This does not reset or discard the Engine's local Tick journal.

### Worker → Engine: replay_complete / recovery_required

`replay_complete` is sent per symbol only after its ACK cursor reaches the high-watermark captured at resume. New live events remain durably queued behind that high-watermark.

`recovery_required` reports a symbol whose continuity cannot be proven. It carries a stable reason code. It is not cleared by reconnect, market-open state, or a latest quote.

## Authentication and single consumer

- The Engine endpoint is `/ws` and requires `Authorization: Bearer <PRICE_FEED_TOKEN>`.
- The secret must be at least 32 characters and is never stored in repository files or query parameters.
- Missing or invalid configuration fails closed.
- A newly authenticated Engine connection supersedes the previous Engine socket. Multi-Engine routing is out of scope.
- The protocol send window is 128 in-flight events per symbol. Backlog is retained in SQLite and drained as contiguous ACKs arrive.

## Resume algorithm

1. Read the Engine cursor, Worker ACK cursor, latest sequence, and retained event range.
2. If the Engine cursor is behind the Worker ACK cursor, mark recovery: the Worker may already have pruned events the Engine no longer has.
3. If the Engine cursor is ahead of the Worker latest sequence, mark recovery: Worker storage was reset or corrupted.
4. If the Engine cursor is ahead of the Worker ACK cursor, verify every intervening event is still retained and the final event epoch matches. This reconciles an ACK lost after the Engine committed its local journal.
5. Capture a per-symbol high-watermark and replay every retained event after the Engine cursor through that high-watermark.
6. Persist and queue live Ticks arriving during replay, but never send them ahead of replay.
7. Once the Engine ACK reaches the high-watermark, send `replay_complete` and deliver live events in sequence order.
8. Any missing sequence or retention gap sets `RECOVERY_REQUIRED`.

## Upstream BiQuote interruption

Worker→Engine disconnect is recoverable: the Worker continues persisting Ticks and replays unacknowledged events after the Engine reconnects.

BiQuote→Worker interruption is different. The Worker cannot reconstruct source Ticks it never received. An established BiQuote upstream-session interruption persists `RECOVERY_REQUIRED` for all seven subscribed symbol lanes because they share one SignalR connection and the Worker cannot prove which symbols missed source events. An unclean Durable Object restart while the persisted upstream session is active has the same all-symbol effect. This is distinct from a per-symbol retention or storage fault, which locks only that symbol. This PR intentionally adds no force-clear endpoint; recovery requires a separately approved procedure. Retained pre-interruption events are replayed and ACKed first, then the Worker emits `recovery_required`; it does not automatically resume executable delivery after reconnect. A separately approved recovery procedure must prove continuity. This prevents a successful Worker replay from being mistaken for proof that no source-side Tick was missed.

## Durability, limits, and isolation

- Tick event rows and per-symbol cursors live in Durable Object SQLite.
- Event insertion and sequence advancement are one synchronous transaction.
- ACK cursor advancement and acknowledged-row pruning are one synchronous transaction.
- A failed durable append is never broadcast as an accepted Tick.
- Unacknowledged retention has a configurable high safety ceiling per symbol. Reaching it marks only that symbol `RECOVERY_REQUIRED`; other symbol lanes continue. The accepted contiguous prefix is replayed before the recovery marker is delivered.
- There is no in-memory-only fallback for accepted Ticks.
- One active Engine consumer is supported; a newer Engine connection supersedes the older socket.

## Authentication

`/ws` requires `Authorization: Bearer <PRICE_FEED_TOKEN>`. Missing Worker configuration fails closed. The token must be stored as a Cloudflare secret, never in the repository or query string.

## Acceptance tests

- Durable append before broadcast.
- Per-symbol monotonic sequence and stream epoch changes.
- Contiguous ACK, duplicate ACK, skipped ACK rejection.
- Lost-ACK reconciliation using the Engine's durable cursor.
- Replay/live high-watermark handoff under concurrent Tick arrival.
- Engine disconnect/reconnect and Worker restart.
- Retention cap, missing sequence, storage failure, and symbol isolation.
- Upstream session interruption persists recovery across reconnect.
- Invalid SignalR frame/ReceiveTick payload handling and per-symbol malformed quote isolation.
- ACK database failure, including failure to persist the recovery marker, remains locally fail-closed.
- Authenticated WebSocket only and one active Engine consumer.


## Verification status

- PR #4 code head: `2579728109eaa73dabaa3f0aea3b66cceb140a01`; final documentation head: `6802f28b1ff6197d6ee7efbb569db4fcc8cd34d8`.
- GitHub Actions PR run [47738628475](https://github.com/heydarlouam/trustmoney-price-feed/actions/runs/47738628475) and final-head run [47738733328](https://github.com/heydarlouam/trustmoney-price-feed/actions/runs/47738733328) passed 39 tests, TypeScript checks, and `wrangler deploy --dry-run`.
- The 39 tests use Node's SQLite implementation with the same SQL schema and transaction semantics. This is not a substitute for live Durable Object acceptance.
- No Cloudflare deployment, production secret change, or live Worker configuration change was made.
- Engine protocol-v1 client support and live replay/ACK/disconnect acceptance remain pending.
