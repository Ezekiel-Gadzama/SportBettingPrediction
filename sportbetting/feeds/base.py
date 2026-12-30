"""Odds feed protocol — websocket first, HTTP fallback. Calendar is SportyBet-only."""
from __future__ import annotations

import abc
import time
from dataclasses import dataclass
from typing import Callable, Iterator

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.models import EventRef, MarketBoard


@dataclass(frozen=True)
class FeedCapabilities:
    has_websocket_odds: bool = False
    has_http_snapshot: bool = False
    needs_login: bool = False
    notes: str = ""
    integration: str = "none"  # none | partial | full


class OddsFeed(abc.ABC):
    bookmaker: Bookmaker

    @abc.abstractmethod
    def capabilities(self) -> FeedCapabilities:
        ...

    def list_football_events(self, *, limit: int = 50) -> list[EventRef]:
        """Odds feeds do not own the fixture list — use match_calendar.upcoming_football()."""
        return []

    def offered_event_ids(self) -> set[str]:
        """The set of ``sr_match_id`` values this book currently offers odds on.

        Used to build a per-book catalog so the scanner only queries a book for
        matches it actually carries (instead of failing on every other match).
        Books that can't enumerate cheaply return an empty set, which means
        "unknown — query anyway".
        """
        return set()

    def match_url(self, event: EventRef) -> str | None:
        """Best-effort URL to the book's page for this match (to place the bet)."""
        return None

    @abc.abstractmethod
    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        """Snapshot odds for one calendar match (canonical sr id + home/away names)."""

    def stream_market_boards(
        self,
        event: EventRef,
        *,
        max_seconds: float = 60.0,
    ) -> Iterator[list[MarketBoard]]:
        end = time.time() + max_seconds
        while time.time() < end:
            yield self.fetch_market_boards(event)
            time.sleep(5.0)


BoardCallback = Callable[[list[MarketBoard]], None]