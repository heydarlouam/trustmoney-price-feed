# Price Worker — operations and acceptance

Everything here is operational documentation for the deployed
`trustmoney-price-feed` Worker. Nothing in this file authorizes a deployment,
a secret change or a Schema change.

## 1. Health

```bash
curl -s "$WORKER/health" | jq
```

Expected: `status: ok`, `protocolVersion: 1`, `feed` in `subscribed|live`,
`symbols: 7`, a `marketStates` entry for all seven symbols, `streamEpoch >= 1`,
and a `journal` block per symbol with
`{highWatermark, acknowledgedSequence, earliestRetainedSequence, streamEpoch, recoveryReason}`.

What the fields mean:

| Field | Meaning | Healthy |
|---|---|---|
| `feed` | upstream SignalR session state | `subscribed` or `live` |
| `symbols` | symbols with a retained quote | `7` |
| `streamEpoch` | current upstream stream epoch | monotonically increasing |
| `journal[s].highWatermark` | highest durably journaled sequence | grows |
| `journal[s].acknowledgedSequence` | highest Engine-ACKed sequence | lags by the in-flight window only |
| `journal[s].recoveryReason` | terminal continuity marker | `null` |
| `marketStates[s]` | effective state (feed-gated) | matches BiQuote REST |

`highWatermark - acknowledgedSequence` growing without bound while the Engine is
connected and `resume` succeeded means the Engine is not ACKing: the session is
not authorized, or the Engine is failing to persist. Investigate before the
5 000-event retention window is exhausted.

## 2. Alerts to configure

| Condition | Meaning | Action |
|---|---|---|
| `feed` not `subscribed`/`live` for > 60 s | BiQuote session lost | check BiQuote status; Worker reconnects with capped backoff |
| `journal.*.recoveryReason != null` | continuity gap, symbol blocked | run the recovery drill (§3) |
| `highWatermark - acknowledgedSequence > 1000` | Engine not ACKing | check Engine `/ready` and its SQLite journal |
| `/ws` returning 401 | Engine token mismatch | re-issue `PRICE_FEED_TOKEN` and `TM_PRICE_FEED_TOKEN` together |
| `/ws` returning 503 `downstream_token_not_configured` | secret missing/short | set the secret; the Worker is deliberately closed |

## 3. Recovery drill (upstream gap)

Symptom: `journal[s].recoveryReason = "upstream_feed_disconnected"` and the
Engine reports the symbol as requiring recovery. Trading on that symbol is
stopped on both sides.

1. Confirm the gap: read `acknowledgedSequence` and `highWatermark`. The Engine
   last durably holds `acknowledgedSequence`; everything after it was never
   delivered.
2. Decide the policy: accept the gap (demo data) or reconstruct it from BiQuote
   history outside this Worker. The Worker never invents ticks.
3. Clear the marker:

   ```bash
   curl -s -X POST "$WORKER/admin/clear-recovery" \
        -H "x-test-token: $TEST_TOKEN" | jq
   ```

4. The Worker broadcasts `resume_required`. On the Engine side the next resume
   answers `recoveryRequired: false`, replays the retained window and
   `replay_complete` triggers the Engine's own recovery handoff
   (`complete_symbol_recovery_after_replay`).
5. Verify: engine `/ready` is `ready: true` again and new `tick_event`s appear
   with `sequence = highWatermark + 1`.

If step 4 does not clear the Engine marker, the Engine cursor and the Worker
`highWatermark` disagree (retention gap or a restored SQLite). That is a real
continuity failure: investigate, do not force it.

## 4. Controlled upstream disconnect test

```bash
curl -s -X POST "$WORKER/admin/test-disconnect" -H "x-test-token: $TEST_TOKEN"
```

Expected sequence on a connected Engine client:

1. `feed_status{feed:"disconnected"}` — all seven Engine market states become
   `unknown` immediately.
2. `recovery_required` per symbol that has journal history.
3. Reconnect transitions `connecting` → `handshaking` → `subscribed` →
   `resume_required`.
4. `resume_state`/`replay_complete` per symbol with `recoveryRequired: true`
   and no `tick_event` for those symbols.
5. No `market_state`, `resume_state`, `replay_complete` or `tick_event` between
   the disconnect and the recovery of the upstream session.

## 5. Acceptance test plan

### 5.1 Unit (`npm test`)

- protocol identity, seven symbols, allowed recovery reasons;
- `planResume` for: first use, fully caught up, partial replay, retention gap,
  Engine cursor ahead, persisted marker, epoch regression, new epoch;
- `resume_state`/`replay_complete` watermark and epoch echo;
- handshake and `tick_event` shape, stable unique `eventId`;
- `resume`/`ack` parsing and rejection of every malformed variant;
- every control frame carries `protocolVersion: 1`.

### 5.2 Static (`npm run typecheck`, `npx wrangler deploy --dry-run`)

Type checking and a bundle build must both pass before any deploy.

### 5.3 Cross-language contract check

The strongest cheap guarantee that the two services still speak one language:
run the Engine's real parser against the Worker's real frame builders.

```bash
# in trustmoney-price-feed
node --experimental-strip-types conformance/emit_frames.ts frames.json

# in trustmoney_engine_v3
python conformance/check_engine.py ../trustmoney-price-feed/frames.json
# prints CONFORMANCE_OK
```

Run this after any frame change in either repository.

### 5.4 Live integration (staging)

1. Worker deployed with a real `PRICE_FEED_TOKEN`; Engine started with the same
   token, `TM_PRICE_FEED_WS_URL` and a real Supabase service role.
2. Engine `/ready` reaches `ready: true` with `protocol_ready: true`.
3. Open symbols receive fresh `tick_event`s; closed symbols receive none.
4. `journal[s].highWatermark == journal[s].acknowledgedSequence` within a few
   seconds on a healthy link.
5. Restart the Engine: it reconnects, resumes from its SQLite cursors, the
   Worker replays the retained window, no duplicate order effects and no gap
   error.
6. Restart the Worker (redeploy): sequences continue from the durable journal,
   the epoch increments, the Engine re-resumes and reports no recovery.
7. Controlled disconnect (§4), then the recovery drill (§3).

### 5.5 End-to-end trading scenarios

With the Order Worker and the Engine connected:

1. live price visible on the client;
2. market order → immediate fill and balance update;
3. pending order with SL/TP → triggered on a later tick;
4. market closes → pending triggers and SL/TP deferred, new orders rejected,
   open positions keep margin;
5. market reopens → first fresh tick is the first tradable price (no gap
   execution at the pre-close level);
6. liquidation: force an account to non-positive equity → one atomic
   liquidation Outbox record with per-symbol price provenance in Supabase;
7. duplicate `request_id` replay returns the original result and never creates
   a second order.
