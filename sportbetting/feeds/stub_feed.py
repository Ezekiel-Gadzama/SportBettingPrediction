"""Placeholder feed until a book's transport is probed."""
from __future__ import annotations

from sportbetting.core.bookmakers import Bookmaker
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.feeds.base import FeedCapabilities, OddsFeed


class StubOddsFeed(OddsFeed):
    def __init__(self, bookmaker: Bookmaker, *, reason: str = "not implemented"):
        self.bookmaker = bookmaker
        self.reason = reason

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            needs_login=self.bookmaker.auth_for_odds == "required",
            notes=f"{self.bookmaker.notes} | stub: {self.reason}",
        )

    def list_football_events(self, *, limit: int = 50) -> list[EventRef]:
        return []

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        return []