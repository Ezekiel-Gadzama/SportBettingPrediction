"""Pick a small set of bookmakers that captures most historical arb profit."""
from __future__ import annotations

import itertools
import json
from dataclasses import dataclass

from sportbetting.arbitrage.store import OpportunityStore
from sportbetting.core.bookmakers import BookmakerId


@dataclass(frozen=True)
class SiteSetReport:
    chosen_books: tuple[str, ...]
    captured_profit_pct: float
    total_profit_pct: float
    coverage_ratio: float
    opportunity_count: int
    captured_count: int


class SiteSetAnalyzer:
    def __init__(self, store: OpportunityStore):
        self.store = store

    def _iter_opportunities(self):
        rows = self.store.con.execute(
            "select books_json, profit_pct from arb_opportunities"
        ).fetchall()
        for books_json, profit in rows:
            yield frozenset(json.loads(books_json)), float(profit)

    def greedy_minimum_set(self, max_books: int = 5) -> SiteSetReport:
        """Greedy set cover on cumulative profit (not just opportunity count)."""
        opps = list(self._iter_opportunities())
        if not opps:
            return SiteSetReport((), 0.0, 0.0, 0.0, 0, 0)
        total_profit = sum(p for _, p in opps)
        all_books: set[str] = set()
        for books, _ in opps:
            all_books.update(books)
        chosen: set[str] = set()
        captured = 0.0
        captured_n = 0
        remaining = list(opps)
        while len(chosen) < max_books and remaining:
            best_book = None
            best_gain = 0.0
            for book in all_books - chosen:
                gain = sum(
                    p for b, p in remaining if book in b
                )
                if gain > best_gain:
                    best_gain = gain
                    best_book = book
            if not best_book or best_gain <= 0:
                break
            chosen.add(best_book)
            still = []
            for b, p in remaining:
                if b.issubset(chosen):
                    captured += p
                    captured_n += 1
                else:
                    still.append((b, p))
            remaining = still
        ratio = captured / total_profit if total_profit else 0.0
        return SiteSetReport(
            chosen_books=tuple(sorted(chosen)),
            captured_profit_pct=captured,
            total_profit_pct=total_profit,
            coverage_ratio=ratio,
            opportunity_count=len(opps),
            captured_count=captured_n,
        )

    def exhaustive_best_subset(
        self,
        *,
        max_books: int = 4,
        universe: list[str] | None = None,
    ) -> SiteSetReport:
        """Try all subsets up to size max_books (small universes only)."""
        opps = list(self._iter_opportunities())
        if not opps:
            return SiteSetReport((), 0.0, 0.0, 0.0, 0, 0)
        total_profit = sum(p for _, p in opps)
        if universe is None:
            universe = sorted({b for books, _ in opps for b in books})
        best: SiteSetReport | None = None
        for k in range(1, min(max_books, len(universe)) + 1):
            for combo in itertools.combinations(universe, k):
                chosen = frozenset(combo)
                captured = 0.0
                captured_n = 0
                for books, p in opps:
                    if books.issubset(chosen):
                        captured += p
                        captured_n += 1
                rep = SiteSetReport(
                    chosen_books=combo,
                    captured_profit_pct=captured,
                    total_profit_pct=total_profit,
                    coverage_ratio=captured / total_profit if total_profit else 0.0,
                    opportunity_count=len(opps),
                    captured_count=captured_n,
                )
                if best is None or captured > best.captured_profit_pct:
                    best = rep
        return best or SiteSetReport((), 0.0, total_profit, 0.0, len(opps), 0)

    @staticmethod
    def format_report(rep: SiteSetReport) -> str:
        lines = [
            f"Books ({len(rep.chosen_books)}): {', '.join(rep.chosen_books) or '(none)'}",
            f"Captured {rep.captured_profit_pct:.2f}% cumulative margin "
            f"from {rep.captured_count}/{rep.opportunity_count} opportunities",
            f"Total pool {rep.total_profit_pct:.2f}% — coverage {rep.coverage_ratio * 100:.1f}%",
        ]
        return "\n".join(lines)