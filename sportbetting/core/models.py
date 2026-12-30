"""Cross-book data shapes for arbitrage."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from sportbetting.core.bookmakers import BookmakerId


@dataclass(frozen=True)
class EventRef:
    """One football match, keyed by Sportradar id when available.

    ``is_live`` separates in-play odds from prematch odds so cross-book
    arbitrage never compares a live price against a stale prematch price.
    """

    sr_match_id: str
    home: str
    away: str
    start_ts_ms: int | None = None
    league: str | None = None
    is_live: bool = False
    played_seconds: int | None = None

    @classmethod
    def from_sr_event_id(cls, event_id: str, home: str, away: str, **kw) -> EventRef:
        tail = str(event_id).split(":")[-1]
        return cls(sr_match_id=tail, home=home, away=away, **kw)


@dataclass
class OutcomeOdds:
    outcome_key: str
    label: str
    decimal_odds: float
    bookmaker: BookmakerId
    market_id: str
    outcome_id: str
    active: bool = True
    fetched_at: float = 0.0
    raw_desc: str = ""


@dataclass
class MarketBoard:
    """Fixed-outcome market: one canonical key + odds per book per outcome."""

    board_key: str
    market_type: str
    specifier: dict[str, str]
    event: EventRef
    outcomes: dict[str, dict[BookmakerId, OutcomeOdds]] = field(default_factory=dict)

    def best_odds_per_outcome(self) -> dict[str, OutcomeOdds]:
        best: dict[str, OutcomeOdds] = {}
        for okey, by_book in self.outcomes.items():
            cand = [q for q in by_book.values() if q.active and q.decimal_odds > 1.0]
            if cand:
                best[okey] = max(cand, key=lambda q: q.decimal_odds)
        return best


@dataclass(frozen=True)
class ArbitrageLeg:
    bookmaker: BookmakerId
    outcome_key: str
    outcome_label: str
    decimal_odds: float
    market_id: str
    outcome_id: str


@dataclass(frozen=True)
class ArbitrageOpportunity:
    event: EventRef
    board_key: str
    market_type: str
    specifier: dict[str, str]
    legs: tuple[ArbitrageLeg, ...]
    profit_pct: float
    implied_sum: float
    detected_at: float
    books_involved: frozenset[BookmakerId]

    def to_row(self) -> dict[str, Any]:
        return {
            "sr_match_id": self.event.sr_match_id,
            "home": self.event.home,
            "away": self.event.away,
            "start_ts_ms": self.event.start_ts_ms,
            "is_live": self.event.is_live,
            "board_key": self.board_key,
            "market_type": self.market_type,
            "specifier_json": json.dumps(self.specifier, sort_keys=True),
            "profit_pct": self.profit_pct,
            "implied_sum": self.implied_sum,
            "detected_at": self.detected_at,
            "books_json": json.dumps(sorted(b.value for b in self.books_involved)),
            "legs_json": json.dumps(
                [
                    {
                        "book": leg.bookmaker.value,
                        "outcome_key": leg.outcome_key,
                        "label": leg.outcome_label,
                        "odds": leg.decimal_odds,
                        "market_id": leg.market_id,
                        "outcome_id": leg.outcome_id,
                    }
                    for leg in self.legs
                ]
            ),
        }