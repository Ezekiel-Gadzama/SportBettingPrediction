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
    ) -> list[TimedOpportunity]:
        rows = self.store.load_rows(since_ts=since_ts, min_duration_sec=min_duration_sec)
        out = []
        for row in rows:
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
        subset = [o for o in all_opps if window_start <= o.detected_at <= window_end]
        if not subset:
            return TimedSiteSetReport(
                (), 0.0, 0, 0, window_hours, window_start, window_end, 0.0,
            )

        universe = sorted({b for o in subset for b in o.books})

        def eval_books(books: tuple[str, ...]) -> TimedSiteSetReport:
            allowed = frozenset(books)
            filtered = [o for o in subset if o.books.issubset(allowed)]
            naive = sum(o.profit_pct for o in filtered)
            sched, taken_n, _ = achievable_profit_in_window(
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

    @staticmethod
    def format_report(rep: TimedSiteSetReport) -> str:
        hrs = rep.window_hours
        return "\n".join([
            f"Window: last {hrs:.1f}h ({_ts(rep.window_start)} -> {_ts(rep.window_end)})",
            f"Books ({len(rep.chosen_books)}): {', '.join(rep.chosen_books) or '(none)'}",
            f"Scheduled profit (one bankroll): {rep.scheduled_profit_pct:.2f}% "
            f"from {rep.opportunities_taken} arbs "
            f"({rep.opportunities_seen} seen, overlaps excluded)",
            f"Naive sum if all at once: {rep.naive_sum_profit_pct:.2f}% "
            f"(efficiency {rep.efficiency_ratio * 100:.1f}%)",
        ])


def _ts(x: float) -> str:
    from datetime import datetime

    return datetime.fromtimestamp(x).strftime("%Y-%m-%d %H:%M")