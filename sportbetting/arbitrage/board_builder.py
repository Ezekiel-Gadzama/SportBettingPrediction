"""Build a MarketBoard variable structure for inspection / debugging."""
from __future__ import annotations

from typing import Any

from sportbetting.core.models import MarketBoard


def board_to_nested_dict(board: MarketBoard) -> dict[str, Any]:
    """
    Nested view:

    {
      "board_key": "...",
      "market_type": "1x2",
      "specifier": {},
      "event": {"sr_match_id", "home", "away"},
      "outcomes": {
         "home": {"sportybet": 2.1, "bet9ja": 2.05, ...},
         "draw": {...},
         "away": {...}
      }
    }
    """
    outcomes: dict[str, dict[str, float]] = {}
    for okey, by_book in board.outcomes.items():
        outcomes[okey] = {
            book.value: q.decimal_odds for book, q in by_book.items()
        }
    return {
        "board_key": board.board_key,
        "market_type": board.market_type,
        "specifier": dict(board.specifier),
        "event": {
            "sr_match_id": board.event.sr_match_id,
            "home": board.event.home,
            "away": board.event.away,
        },
        "outcomes": outcomes,
    }