"""Feeds still probing — surface errors clearly in logs."""
from __future__ import annotations

from sportbetting.core.bookmakers import Bookmaker
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.feeds.base import FeedCapabilities, OddsFeed
from sportbetting.feeds.stub_feed import StubOddsFeed


class AttemptOddsFeed(OddsFeed):
    """Wraps stub; documents next probe target from BOOKMAKER_WEBSOCKET.md."""

    def __init__(self, bookmaker: Bookmaker, *, probe_note: str):
        self.bookmaker = bookmaker
        self._stub = StubOddsFeed(bookmaker, reason=probe_note)
        self._note = probe_note

    def capabilities(self) -> FeedCapabilities:
        c = self._stub.capabilities()
        return FeedCapabilities(
            has_http_snapshot=False,
            has_websocket_odds=bool(self.bookmaker.odds_ws_url),
            needs_login=c.needs_login,
            integration="none",
            notes=self._note,
        )

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        return self._stub.fetch_market_boards(event)