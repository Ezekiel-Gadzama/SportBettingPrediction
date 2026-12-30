"""Find arbitrage on merged MarketBoards."""
from __future__ import annotations

import time
from typing import Iterable

from sportbetting.arbitrage.math import evaluate
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.markets import is_standalone_arb_market, required_outcome_keys
from sportbetting.core.models import (
    ArbitrageLeg,
    ArbitrageOpportunity,
    MarketBoard,
    OutcomeOdds,
)

# Explicit partitions of the full-time match-result space {home, draw, away}.
# Each partition is a tuple of *semantic* outcome keys that together cover every
# possible result exactly once (disjoint + complete).  The 3-way 1X2 form
# ({home}+{draw}+{away}) is detected standalone; these are the 2-way
# cross-market forms.  Hand-verified — do not generalize.
_RESULT_PARTITIONS: tuple[tuple[str, str], ...] = (
    ("home", "x2"),   # {home}            + {draw, away}
    ("draw", "12"),   # {draw}            + {home, away}
    ("away", "1x"),   # {away}            + {home, draw}
)


def _semantic_result(market_type: str, outcome_key: str, specifier: dict) -> str | None:
    """Map a board outcome to a semantic result key in {home,draw,away,1x,12,x2}.

    Asian-handicap half-lines are the equivalent 2-way result split:
      * hcp = -0.5  ->  "home"={H},  "away"={D,A}
      * hcp = +0.5  ->  "home"={H,D}, "away"={A}
    Integer (0, -1, ...) and quarter (-0.25, -0.75, ...) handicap lines carry a
    push or a split bet, so they are excluded from clean arbitrage.
    """
    if market_type == "1x2":
        return {"home": "home", "draw": "draw", "away": "away"}.get(outcome_key)
    if market_type == "double_chance":
        return {"1x": "1x", "12": "12", "x2": "x2"}.get(outcome_key)
    if market_type == "asian_handicap":
        try:
            line = float(str(specifier.get("hcp", "")))
        except (TypeError, ValueError):
            return None
        if abs(line + 0.5) < 1e-6:
            return "home" if outcome_key == "home" else "x2"
        if abs(line - 0.5) < 1e-6:
            return "1x" if outcome_key == "home" else "away"
        return None
    return None


def detect_arbitrage(
    board: MarketBoard,
    *,
    min_profit_pct: float = 0.0,
    min_books: int = 2,  # any two books (not necessarily SportyBet)
    now: float | None = None,
) -> ArbitrageOpportunity | None:
    if not is_standalone_arb_market(board.market_type):
        # double chance / draw-no-bet outcomes overlap or push — handled by
        # cross-market detection instead of standalone.
        return None
    req = required_outcome_keys(board.market_type)
    if req is not None:
        present = {k for k, by_book in board.outcomes.items() if by_book}
        if present != set(req):
            return None
    best = board.best_odds_per_outcome()
    expected_keys = req if req is not None else set(board.outcomes.keys())
    if board.market_type == "ht_ft" and len(expected_keys) < 9:
        return None
    if not expected_keys.issubset(best.keys()):
        return None
    res = evaluate(best)
    if not res or res.profit_pct < min_profit_pct:
        return None
    legs: list[ArbitrageLeg] = []
    books: set[BookmakerId] = set()
    for okey, q in sorted(best.items()):
        legs.append(
            ArbitrageLeg(
                bookmaker=q.bookmaker,
                outcome_key=okey,
                outcome_label=q.label,
                decimal_odds=q.decimal_odds,
                market_id=q.market_id,
                outcome_id=q.outcome_id,
            )
        )
        books.add(q.bookmaker)
    if len(books) < min_books:
        return None
    ts = now if now is not None else time.time()
    return ArbitrageOpportunity(
        event=board.event,
        board_key=board.board_key,
        market_type=board.market_type,
        specifier=dict(board.specifier),
        legs=tuple(legs),
        profit_pct=res.profit_pct,
        implied_sum=res.implied_sum,
        detected_at=ts,
        books_involved=frozenset(books),
    )


def detect_cross_market(
    boards: Iterable[MarketBoard],
    *,
    min_profit_pct: float = 0.0,
    min_books: int = 2,
    now: float | None = None,
) -> list[ArbitrageOpportunity]:
    """Arbs formed by combining outcomes from DIFFERENT markets that together
    partition the match result (e.g. double-chance "1X" + 1X2 "2")."""
    boards = list(boards)
    if not boards:
        return []
    event = boards[0].event

    # best odds per semantic result outcome (home/draw/away/1x/12/x2)
    best: dict[str, OutcomeOdds] = {}
    for b in boards:
        for okey, by_book in b.outcomes.items():
            sem = _semantic_result(b.market_type, okey, b.specifier)
            if sem is None:
                continue
            cands = [q for q in by_book.values() if q.active and q.decimal_odds > 1.0]
            if not cands:
                continue
            q = max(cands, key=lambda x: x.decimal_odds)
            if sem not in best or q.decimal_odds > best[sem].decimal_odds:
                best[sem] = q

    ts = now if now is not None else time.time()
    out: list[ArbitrageOpportunity] = []
    for partition in _RESULT_PARTITIONS:
        selected = {k: best[k] for k in partition if k in best}
        if len(selected) != len(partition):
            continue
        res = evaluate(selected)
        if not res or res.profit_pct < min_profit_pct:
            continue
        books = {q.bookmaker for q in selected.values()}
        if len(books) < min_books:
            continue
        legs = tuple(
            ArbitrageLeg(
                bookmaker=q.bookmaker,
                outcome_key=sem,
                outcome_label=q.label,
                decimal_odds=q.decimal_odds,
                market_id=q.market_id,
                outcome_id=q.outcome_id,
            )
            for sem, q in sorted(selected.items())
        )
        combo_key = "result_combo|" + "+".join(partition)
        out.append(ArbitrageOpportunity(
            event=event,
            board_key=combo_key,
            market_type="result_combo",
            specifier={},
            legs=legs,
            profit_pct=res.profit_pct,
            implied_sum=res.implied_sum,
            detected_at=ts,
            books_involved=frozenset(books),
        ))
    return out


def detect_all(
    boards: Iterable[MarketBoard],
    **kwargs,
) -> list[ArbitrageOpportunity]:
    out: list[ArbitrageOpportunity] = []
    for b in boards:
        opp = detect_arbitrage(b, **kwargs)
        if opp:
            out.append(opp)
    out.extend(detect_cross_market(boards, **kwargs))
    return out
