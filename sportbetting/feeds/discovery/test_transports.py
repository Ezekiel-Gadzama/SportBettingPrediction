"""Smoke-test HTTP + websocket transports (run via run_arbitrage_bot.py test-ws)."""
from __future__ import annotations

import time
from dataclasses import dataclass, field

from sportbetting.core.bookmakers import BookmakerId
from sportbetting.feeds.registry import build_feeds


@dataclass
class TransportResult:
    book: str
    http_ok: bool = False
    http_boards: int = 0
    ws_ok: bool = False
    error: str = ""
    detail: dict = field(default_factory=dict)


def test_all(
    *,
    sample_match_id: str | None = None,
    books: list[BookmakerId] | None = None,
    ws_seconds: float = 12.0,
) -> list[TransportResult]:
    feeds = build_feeds(books)
    results: list[TransportResult] = []
    from Database.Get_data.sportybet_api import upcoming_matches as um

    if sample_match_id:
        mid = sample_match_id
        ev_row = {"event_id": mid}
        um_row = um.get_upcoming_football_matches(24)
        match_meta = next((m for m in um_row if str(m.get("match_id")) == mid), None)
        home = (match_meta or {}).get("home") or "Home"
        away = (match_meta or {}).get("away") or "Away"
    else:
        rows = um.get_upcoming_football_matches(6)
        if not rows:
            return [TransportResult(book="*", error="no upcoming sportybet matches")]
        match_meta = rows[0]
        mid = str(match_meta["match_id"])
        home, away = match_meta["home"], match_meta["away"]

    from sportbetting.core.models import EventRef

    event = EventRef.from_sr_event_id(mid, home, away)

    for bid, feed in feeds.items():
        tr = TransportResult(book=bid.value)
        cap = feed.capabilities()
        try:
            if cap.has_http_snapshot:
                boards = feed.fetch_market_boards(event)
                tr.http_ok = len(boards) > 0
                tr.http_boards = len(boards)
        except Exception as e:
            tr.error = f"http: {e!s}"[:200]
        if cap.has_websocket_odds:
            try:
                n = 0
                for batch in feed.stream_market_boards(event, max_seconds=ws_seconds):
                    n = len(batch)
                tr.ws_ok = n > 0
                tr.detail["ws_boards"] = n
            except Exception as e:
                tr.error = (tr.error + f" ws: {e!s}")[:240]
        results.append(tr)
        time.sleep(0.5)
    return results