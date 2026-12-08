# Price Worker — defect status

Date: 2026-12-08.

## Superseded: durable price journal and storage write exhaustion

The previous implementation persisted every live tick, ACK cursor, latest-price
snapshot, and market-state snapshot in the Durable Object. This caused excessive
Durable Object SQLite row writes and could exhaust the Free-tier write allowance.
The previous local acceptance also observed intermittent
`durable_tick_append_failed` errors under the highest tick rate.

The production design no longer requires a Worker-side price journal:

- latest prices and market states are in-memory only;
- per-symbol sequence counters are in-memory only;
- Engine SQLite remains the durable cursor and acceptance record;
- reconnect resumes from the Engine's committed cursor;
- no price history is replayed or stored by the Worker;
- the Engine remains not-ready until fresh prices arrive for all seven symbols.

This removes the high-frequency Durable Object storage writes instead of
masking the error or silently dropping ticks.

## Acceptance still required

The change is not considered complete until:

1. Worker CI passes (unit tests, TypeScript, bundle build, Engine contract check).
2. Deployment succeeds.
3. `GET /health` returns HTTP 200 and `deliveryMode: "memory_only"`.
4. The Engine establishes the authenticated WebSocket session and receives all
   seven fresh symbols.
5. Engine restart and Worker restart both recover using the Engine's durable
   cursors, without sequence/epoch errors.
6. A controlled upstream disconnect marks symbols unknown and recovery restores
   readiness only after fresh quotes arrive.

A healthy HTTP handler alone is not proof of trading readiness.
