# Open defects found by live local acceptance

Date: 2026-12-08. Environment: `wrangler dev` (workerd 4.171) with real BiQuote
upstream plus the Engine's own `scripts/price_feed_smoke.py` and
`scripts/price_feed_local_probe.py` from `trustmoney_engine_v3`.

Reproduction:

```bash
rm -rf .wrangler/state
npx wrangler dev --port 8794 \
  --var TEST_TOKEN:local-test-token \
  --var PRICE_FEED_TOKEN:local-price-feed-token-0123456789abcd

# terminal 2, in trustmoney_engine_v3
PRICE_WORKER_BASE_URL=http://127.0.0.1:8794 \
PRICE_WORKER_WS_URL=ws://127.0.0.1:8794/ws \
PRICE_WORKER_TEST_TOKEN=local-test-token \
TM_PRICE_FEED_TOKEN=local-price-feed-token-0123456789abcd \
python scripts/price_feed_smoke.py
```

## D1 — `durable_tick_append_failed` blocks the busiest symbol

Observed three times on a clean journal: one symbol (the fastest ticking one,
`XAUUSD` in the last run) is marked
`recovery = {XAUUSD: durable_tick_append_failed}` while every other symbol keeps
advancing normally. The symbol then stays blocked until an operator calls
`POST /admin/clear-recovery`.

The transaction is `TickJournal.append`: read cursor, insert journal row, upsert
cursor. Because the sequence is derived from the cursor inside the same
synchronous transaction, a duplicate key looks unlikely; the working suspicion
is a storage/transaction error raised under the fastest write rate (the local
SQLite backend, or a nested `transactionSync`). This is **not** the retention
path — that one reports `unacknowledged_retention_limit_reached` and requires
5 000 rows.

The blocker for diagnosis is that `Pokemon`
`PriceHub.appendTick` catches the error and drops it:

```ts
} catch {
  this.markSymbolRecovery(input.symbol, RECOVERY_REASON_APPEND_FAILED);
  return null;
}
```

Nothing is logged, so `/health` says only `durable_tick_append_failed` and the
worker log contains no cause.

Required work:

1. Log the caught error (`console.error` with symbol and message) before marking
   recovery, so the cause is observable in `wrangler tail` and in tests.
2. Reproduce with that logging in place and fix the underlying cause.
3. If the cause turns out to be recoverable (a transient storage error), retry
   the append once inside the transaction instead of failing the symbol closed.

## D2 — no `recovery_required` frame is seen after a controlled disconnect

`scripts/price_feed_smoke.py` fails at
`worker_recovery_required_events_missing` even though all seven symbols report
`recoveryRequired: true` through `resume_state`, and
`/health` `recovery` is empty at the end of the run.

So the Engine learns about the discontinuity from `resume_state` (which is
correct) but never observes a standalone `recovery_required` frame.

Relevant code: `PriceHub.setFeedStatus` marks sockets `resumed = false` and
broadcasts `feed_status`, then calls `markUpstreamDiscontinuity()`, which
journal-marks and broadcasts `recovery_required` per symbol. Either
`markUpstreamDiscontinuity` is not reached when the status was already
non-healthy, or its broadcasts do not reach the Engine socket in that state.

Required work: instrument the transition (`previous`, `next`, and how many
symbols were marked/broadcast) and make the observed behaviour match
docs/OPERATIONS.md §5.4 step 6, which promises a `recovery_required` per symbol
with history.

## Not covered by these defects

The following parts of the same run behaved correctly:

- authenticated v1 handshake with all seven symbols and `feed: live`;
- `resume` → 7 × `resume_state` → retained ticks → 7 × `replay_complete`, with
  the announced watermark/epoch echoed exactly;
- ACK-driven pruning: `highWatermark` and `acknowledgedSequence` advanced
  together (`XAUUSD` 306/252 after ~35 s);
- the Engine durably persisted ticks for every healthy symbol;
- Engine market states and BiQuote REST states agreed with no mismatch;
- the Engine refused to become `ready` while any symbol required recovery.
