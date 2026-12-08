"""Validate memory-only resume ordering against the real Engine parser."""

from __future__ import annotations

import asyncio
import json
import sys

from trustmoney_engine.marketdata.price_feed import PriceFeedClient
from trustmoney_engine.marketdata.state import MarketState

SYMBOLS = ["XAUUSD", "XAGUSD", "BTCUSD", "ETHUSD", "UKOIL", "USOIL", "US30"]


def main(path: str) -> None:
    with open(path, encoding="utf-8") as handle:
        frames: dict[str, str] = json.load(handle)

    cursors = {
        symbol: {"sequence": 0, "streamEpoch": 0} for symbol in SYMBOLS
    }
    persisted: list[tuple[str, int, int]] = []
    replayed: list[str] = []

    def persist(quote: object, event_id: str, sequence: int, epoch: int) -> bool:
        del quote
        persisted.append((event_id, sequence, epoch))
        cursors["XAUUSD"] = {"sequence": sequence, "streamEpoch": epoch}
        return True

    async def on_replay_complete(symbol: str) -> None:
        replayed.append(symbol)

    client = PriceFeedClient(
        "wss://example.invalid/ws",
        MarketState(5.0),
        price_feed_token="x" * 32,
        source_cursors=lambda: cursors,
        on_tick_event=persist,
        on_replay_complete=on_replay_complete,
    )

    assert client.handle_message(frames["connected"]) is True
    client.handle_message(frames["memory_resume_state"])
    client.handle_message(frames["memory_replay_complete"])
    asyncio.run(client._flush_quote_callbacks())

    assert replayed == ["XAUUSD"], f"empty replay handoff failed: {replayed}"
    assert client._resume_high_watermarks["XAUUSD"] == 0

    # In memory-only mode, live delivery starts after the empty replay handoff.
    client.handle_message(frames["tick_event"])
    asyncio.run(client._flush_quote_callbacks())
    assert persisted == [("1:XAUUSD:1", 1, 1)], persisted
    assert client._pending_acks
    assert client._pending_acks[0]["sequence"] == 1

    print("MEMORY_RESUME_CONFORMANCE_OK")
    print("persisted:", persisted)
    print("replayed:", replayed)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: check_memory_resume.py <frames.json>")
    main(sys.argv[1])
