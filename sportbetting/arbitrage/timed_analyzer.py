"""Minimum book set maximizing *scheduled* profit over a data collection window."""
from __future__ import annotations

import itertools
import json
import time
from dataclasses import dataclass

from sportbetting.arbitrage.scheduler import TimedOpportunity, achievable_profit_in_window
from sportbetting.arbitrage.store import OpportunityStore


@dataclass(frozen=True)
class TimedSiteSetReport:
    chosen_books: tuple[str, ...]
    scheduled_profit_pct: float
    opportunities_taken: int
    opportunities_seen: int
    window_hours: float
    window_start: float
    window_end: float
    naive_sum_profit_pct: float
    compounded_profit_pct: float = 0.0
    compounded_20pct_profit_pct: float = 0.0

    @property
    def efficiency_ratio(self) -> float:
        if self.naive_sum_profit_pct <= 0:
            return 0.0
        return self.scheduled_profit_pct / self.naive_sum_profit_pct


class TimedSiteSetAnalyzer:
    def __init__(self, store: OpportunityStore):
        self.store = store

    def _load_timed(
        self,
        since_ts: float | None = None,
        min_duration_sec: float | None = None,
        opp_ids: frozenset[int] | None = None,
    ) -> list[TimedOpportunity]:
        rows = self.store.load_rows(since_ts=since_ts, min_duration_sec=min_duration_sec)
        out = []
        for row in rows:
            if opp_ids is not None and int(row["id"]) not in opp_ids:
                continue
            books = frozenset(json.loads(row["books_json"]))
            t = TimedOpportunity.from_store_row({
                "id": row["id"],
                "detected_at": row["detected_at"],
                "profit_pct": row["profit_pct"],
                "books": frozenset(books),
                "sr_match_id": row["sr_match_id"],
                "market_type": row["market_type"],
                "board_key": row["board_key"],
                "start_ts_ms": row.get("start_ts_ms"),
                "duration_sec": row.get("duration_sec"),
            })
            out.append(t)
        return out

    def best_books_scheduled(
        self,
        *,
        max_books: int = 5,
        window_hours: float = 24.0,
        window_end: float | None = None,
        exhaustive: bool = False,
        min_duration_sec: float = 10.0,
    ) -> TimedSiteSetReport:
        window_end = window_end or time.time()
        window_start = window_end - window_hours * 3600.0
        all_opps = self._load_timed(since_ts=window_start, min_duration_sec=min_duration_sec)
        subset = [o for o in all_opps if window_start <= (o.found_at or o.detected_at) <= window_end]
        if not subset:
            return TimedSiteSetReport(
                (), 0.0, 0, 0, window_hours, window_start, window_end, 0.0,
            )

        universe = sorted({b for o in subset for b in o.books})

        def eval_books(books: tuple[str, ...]) -> TimedSiteSetReport:
            allowed = frozenset(books)
            filtered = [o for o in subset if o.books.issubset(allowed)]
            naive = sum(o.profit_pct for o in filtered)
            sched, taken_n, chosen = achievable_profit_in_window(
                filtered, window_start, window_end,
            )
            return TimedSiteSetReport(
                chosen_books=books,
                scheduled_profit_pct=sched,
                opportunities_taken=taken_n,
                opportunities_seen=len(filtered),
                window_hours=window_hours,
                window_start=window_start,
                window_end=window_end,
                naive_sum_profit_pct=naive,
                compounded_profit_pct=_compounded_profit_pct(chosen),
                compounded_20pct_profit_pct=_compounded_profit_pct(chosen, stake_frac=0.20),
            )

        best: TimedSiteSetReport | None = None
        if exhaustive and len(universe) <= 10:
            for k in range(1, min(max_books, len(universe)) + 1):
                for combo in itertools.combinations(universe, k):
                    rep = eval_books(combo)
                    if best is None or rep.scheduled_profit_pct > best.scheduled_profit_pct:
                        best = rep
        else:
            chosen: list[str] = []
            for _ in range(max_books):
                best_add: str | None = None
                best_score = -1.0
                for book in universe:
                    if book in chosen:
                        continue
                    trial = tuple(sorted(chosen + [book]))
                    score = eval_books(trial).scheduled_profit_pct
                    if score > best_score:
                        best_score = score
                        best_add = book
                if best_add is None:
                    break
                if best is not None and best_score <= best.scheduled_profit_pct:
                    break
                chosen.append(best_add)
                best = eval_books(tuple(sorted(chosen)))

        return best or TimedSiteSetReport(
            (), 0.0, 0, 0, window_hours, window_start, window_end, 0.0,
        )

    def smallest_set_for_max_profit(
        self,
        *,
        window_hours: float = 24.0,
        window_end: float | None = None,
        min_duration_sec: float = 10.0,
        exhaustive_limit: int = 12,
        opp_ids: frozenset[int] | None = None,
    ) -> TimedSiteSetReport:
        """Smallest book set that still reaches the maximum scheduled profit."""
        window_end = window_end or time.time()
        window_start = window_end - window_hours * 3600.0
        all_opps = self._load_timed(
            since_ts=window_start,
            min_duration_sec=min_duration_sec,
            opp_ids=opp_ids,
        )
        subset = [o for o in all_opps if window_start <= (o.found_at or o.detected_at) <= window_end]
        if not subset:
            return TimedSiteSetReport(
                (), 0.0, 0, 0, window_hours, window_start, window_end, 0.0,
            )

        universe = sorted({b for o in subset for b in o.books})

        def eval_books(books: tuple[str, ...]) -> TimedSiteSetReport:
            allowed = frozenset(books)
            filtered = [o for o in subset if o.books.issubset(allowed)]
            naive = sum(o.profit_pct for o in filtered)
            sched, taken_n, chosen = achievable_profit_in_window(
                filtered, window_start, window_end,
            )
            return TimedSiteSetReport(
                chosen_books=books,
                scheduled_profit_pct=sched,
                opportunities_taken=taken_n,
                opportunities_seen=len(filtered),
                window_hours=window_hours,
                window_start=window_start,
                window_end=window_end,
                naive_sum_profit_pct=naive,
                compounded_profit_pct=_compounded_profit_pct(chosen),
                compounded_20pct_profit_pct=_compounded_profit_pct(chosen, stake_frac=0.20),
            )

        full = eval_books(tuple(universe))
        target = full.scheduled_profit_pct
        eps = 1e-9

        if len(universe) <= exhaustive_limit:
            for k in range(1, len(universe) + 1):
                hits: list[TimedSiteSetReport] = []
                for combo in itertools.combinations(universe, k):
                    rep = eval_books(combo)
                    if rep.scheduled_profit_pct + eps >= target:
                        hits.append(rep)
                if hits:
                    hits.sort(key=lambda r: (-r.scheduled_profit_pct, r.chosen_books))
                    return hits[0]
            return full

        def rank(books: tuple[str, ...]) -> tuple[float, float, float]:
            allowed = frozenset(books)
            filtered = [o for o in subset if o.books.issubset(allowed)]
            naive = sum(o.profit_pct for o in filtered)
            sched, _, _ = achievable_profit_in_window(
                filtered, window_start, window_end,
            )
            # 1-book sets score 0 scheduled profit because every arb needs 2+ books.
            partial = sum(o.profit_pct for o in subset if o.books & allowed)
            return (sched, naive, partial)

        chosen: list[str] = []
        best = eval_books(())
        best_key = rank(())
        while best.scheduled_profit_pct + eps < target:
            best_add: str | None = None
            best_trial = best_key
            for book in universe:
                if book in chosen:
                    continue
                trial = tuple(sorted(chosen + [book]))
                key = rank(trial)
                if key > best_trial:
                    best_trial = key
                    best_add = book
            if best_add is None:
                break
            chosen.append(best_add)
            chosen_t = tuple(sorted(chosen))
            best = eval_books(chosen_t)
            best_key = rank(chosen_t)

        if best.scheduled_profit_pct + eps < target:
            return full

        pruned = list(best.chosen_books)
        changed = True
        while changed and pruned:
            changed = False
            for book in list(pruned):
                trial = tuple(b for b in pruned if b != book)
                if not trial:
                    continue
                rep = eval_books(trial)
                if rep.scheduled_profit_pct + eps >= target:
                    pruned = list(trial)
                    best = rep
                    changed = True
                    break
        return best

    @staticmethod
    def format_report(
        rep: TimedSiteSetReport,
        scheduled: list[TimedOpportunity] | None = None,
    ) -> str:
        hrs = rep.window_hours
        return "\n".join([
            f"Window: last {hrs:.1f}h ({_ts(rep.window_start)} -> {_ts(rep.window_end)})",
            _format_books_line(rep.chosen_books, scheduled),
            *(
                [_format_scheduled_markets_line(scheduled)]
                if scheduled is not None
                else []
            ),
            f"Scheduled profit (one bankroll): {rep.scheduled_profit_pct:.2f}% "
            f"from {rep.opportunities_taken} arbs "
            f"({rep.opportunities_seen} seen, overlaps and missed quotes excluded)",
            f"Compounded profit if reinvested: {rep.compounded_profit_pct:.2f}%",
            f"Compounded profit if staking 20% of bankroll each time: "
            f"{rep.compounded_20pct_profit_pct:.2f}%",
            f"Naive sum if all at once: {rep.naive_sum_profit_pct:.2f}% "
            f"(efficiency {rep.efficiency_ratio * 100:.1f}%)",
        ])


def scheduled_book_use_counts(
    chosen_books: tuple[str, ...],
    scheduled: list[TimedOpportunity],
) -> dict[str, int]:
    """Count each chosen book once per scheduled arb it appears on."""
    counts = {book: 0 for book in chosen_books}
    for opp in scheduled:
        for book in opp.books:
            if book in counts:
                counts[book] += 1
    return counts


def _format_books_line(
    chosen_books: tuple[str, ...],
    scheduled: list[TimedOpportunity] | None,
) -> str:
    if not chosen_books:
        return "Books (0): (none)"
    if scheduled is None:
        ordered = chosen_books
        parts = ", ".join(ordered)
    else:
        counts = scheduled_book_use_counts(chosen_books, scheduled)
        # Most-used first; name keeps a stable order when counts tie.
        ordered = sorted(chosen_books, key=lambda book: (-counts[book], book))
        parts = ", ".join(f"{book}({counts[book]})" for book in ordered)
    return f"Books ({len(chosen_books)}): {parts}"


def _format_scheduled_markets_line(scheduled: list[TimedOpportunity]) -> str:
    """Most common markets among scheduled arbs, with per-market counts."""
    counts: dict[str, int] = {}
    for opp in scheduled:
        name = str(opp.market_type or "").strip() or "(unknown)"
        counts[name] = counts.get(name, 0) + 1
    if not counts:
        return "Markets (scheduled arbs) (0): (none)"
    ordered = sorted(counts, key=lambda name: (-counts[name], name))
    parts = ", ".join(f"{name}({counts[name]})" for name in ordered)
    return f"Markets (scheduled arbs) ({len(counts)}): {parts}"


def _compounded_profit_pct(
    chosen: list[TimedOpportunity],
    *,
    stake_frac: float = 1.0,
) -> float:
    """Bankroll growth if each scheduled arb is taken in lock order.

    ``stake_frac`` is the share of the *current* total bankroll staked on
    each arb. Profit is added back before the next stake. ``1.0`` reinvests
    the whole bankroll; ``0.20`` stakes 20% of the current total each time.
    """
    bankroll = 1.0
    for opp in sorted(chosen, key=lambda o: (o.detected_at, o.end_at, o.opp_id)):
        bankroll *= 1.0 + stake_frac * opp.profit_pct / 100.0
    return (bankroll - 1.0) * 100.0


def _ts(x: float) -> str:
    from datetime import datetime

    return datetime.fromtimestamp(x).strftime("%Y-%m-%d %H:%M")