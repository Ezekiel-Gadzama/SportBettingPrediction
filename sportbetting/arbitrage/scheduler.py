"""Pick a max-profit one-bankroll sequence of takeable, non-overlapping arbs."""
from __future__ import annotations

import sys
from dataclasses import dataclass

from sportbetting.arbitrage.market_duration import opportunity_interval


@dataclass(frozen=True)
class TimedOpportunity:
    opp_id: int
    detected_at: float
    end_at: float
    profit_pct: float
    books: frozenset[str]
    sr_match_id: str
    market_type: str
    board_key: str
    found_at: float = 0.0
    duration_sec: float = 0.0

    @property
    def appear_at(self) -> float:
        return self.found_at or self.detected_at

    @property
    def disappear_at(self) -> float:
        return self.appear_at + max(0.0, float(self.duration_sec or 0.0))

    @classmethod
    def from_store_row(cls, row: dict) -> TimedOpportunity:
        found_at = float(row["detected_at"])
        start, end = opportunity_interval(
            found_at,
            row.get("market_type") or "",
            row.get("board_key") or "",
            kickoff_ts_ms=row.get("start_ts_ms"),
        )
        duration = row.get("duration_sec")
        return cls(
            opp_id=int(row["id"]),
            detected_at=start,
            end_at=end,
            profit_pct=float(row["profit_pct"]),
            books=row["books"],
            sr_match_id=str(row["sr_match_id"]),
            market_type=str(row.get("market_type") or ""),
            board_key=str(row.get("board_key") or ""),
            found_at=found_at,
            duration_sec=0.0 if duration is None else float(duration),
        )


def _can_follow(prev: TimedOpportunity, curr: TimedOpportunity) -> bool:
    """True when one bankroll can take ``curr`` after ``prev``.

    Lock windows may touch (prev ends as curr starts) only when ``prev``
    actually occupied time before ``curr`` starts. Two arbs at the same
    instant cannot both be taken, including zero-length leftover locks.
    """
    if prev.end_at < curr.detected_at:
        return True
    if prev.end_at > curr.detected_at:
        return False
    return prev.detected_at < curr.detected_at


def _time_overlaps(a: TimedOpportunity, b: TimedOpportunity) -> bool:
    first, second = (a, b) if (a.detected_at, a.end_at, a.opp_id) <= (b.detected_at, b.end_at, b.opp_id) else (b, a)
    return not _can_follow(first, second)


def _lock_blocks_entry(lock: TimedOpportunity, t: float) -> bool:
    """Capital lock occupies [lock_start, settle). Settle instant is free."""
    return lock.detected_at <= t < lock.end_at


def _quote_enterable(opp: TimedOpportunity, others: list[TimedOpportunity]) -> bool:
    """True when some instant in the quote lifetime is not capital-locked."""
    appear = opp.appear_at
    disappear = opp.disappear_at
    if disappear < appear:
        return False
    blocked = [
        (other.detected_at, other.end_at)
        for other in others
        if other.opp_id != opp.opp_id and other.end_at > other.detected_at
    ]
    if not blocked:
        return True
    blocked.sort()
    t = appear
    for start, end in blocked:
        if end <= t:
            continue
        if start > disappear:
            break
        if start > t:
            return True
        if end > t:
            t = end
        if t > disappear:
            return False
    return t <= disappear


def _locks_conflict_with_chosen(
    cand: TimedOpportunity,
    chosen: list[TimedOpportunity],
) -> bool:
    return any(_time_overlaps(prev, cand) for prev in chosen)


def _can_add(
    cand: TimedOpportunity,
    chosen: list[TimedOpportunity],
    *,
    same_match_exclusion: bool,
    used_matches: set[str] | None = None,
) -> bool:
    """True when ``cand`` can join ``chosen`` under lock and quote-lifetime rules."""
    if same_match_exclusion:
        matches = used_matches if used_matches is not None else {o.sr_match_id for o in chosen}
        if cand.sr_match_id in matches:
            return False
    if _locks_conflict_with_chosen(cand, chosen):
        return False
    if not _quote_enterable(cand, chosen):
        return False
    for prev in chosen:
        if not _quote_enterable(prev, chosen + [cand]):
            return False
    return True


def _schedule_time_wis(
    opportunities: list[TimedOpportunity],
) -> tuple[float, list[TimedOpportunity]]:
    """Exact max-profit subset with no overlapping capital-lock intervals."""
    items = sorted(opportunities, key=lambda o: (o.end_at, o.detected_at, -o.profit_pct, o.opp_id))
    n = len(items)
    pred = [-1] * n
    dp = [0.0] * n
    for i in range(n):
        best_prev = 0.0
        best_j = -1
        for j in range(i):
            if _can_follow(items[j], items[i]) and dp[j] > best_prev:
                best_prev = dp[j]
                best_j = j
        pred[i] = best_j
        dp[i] = items[i].profit_pct + best_prev

    if n == 0:
        return 0.0, []
    end_i = max(range(n), key=lambda i: dp[i])
    total = dp[end_i]
    chosen: list[TimedOpportunity] = []
    i = end_i
    while i >= 0:
        chosen.append(items[i])
        i = pred[i]
    chosen.reverse()
    return total, chosen


def _greedy_takeable(
    items: list[TimedOpportunity],
    *,
    same_match_exclusion: bool,
) -> tuple[float, list[TimedOpportunity]]:
    chosen: list[TimedOpportunity] = []
    used: set[str] = set()
    profit = 0.0
    for cand in sorted(items, key=lambda o: (-o.profit_pct, o.appear_at, o.opp_id)):
        if _can_add(
            cand, chosen,
            same_match_exclusion=same_match_exclusion,
            used_matches=used,
        ):
            chosen.append(cand)
            used.add(cand.sr_match_id)
            profit += cand.profit_pct
    chosen.sort(key=lambda o: (o.detected_at, o.opp_id))
    return profit, chosen


def _schedule_takeable_exact(
    items: list[TimedOpportunity],
    *,
    same_match_exclusion: bool,
) -> tuple[float, list[TimedOpportunity]]:
    """Exact max-profit set: non-overlapping locks and each quote still takeable."""
    ordered = sorted(items, key=lambda o: -o.profit_pct)
    n = len(ordered)
    suffix = [0.0] * (n + 1)
    for i in range(n - 1, -1, -1):
        suffix[i] = suffix[i + 1] + max(0.0, ordered[i].profit_pct)

    greedy_profit, greedy_chosen = _greedy_takeable(
        items, same_match_exclusion=same_match_exclusion,
    )
    best_profit = greedy_profit
    best: list[TimedOpportunity] = list(greedy_chosen)

    def rec(idx: int, profit: float, chosen: list[TimedOpportunity], used_matches: set[str]) -> None:
        nonlocal best_profit, best
        if profit + suffix[idx] <= best_profit + 1e-12:
            return
        if idx == n:
            if profit > best_profit:
                best_profit = profit
                best = list(chosen)
            return
        cand = ordered[idx]
        if _can_add(
            cand, chosen,
            same_match_exclusion=same_match_exclusion,
            used_matches=used_matches,
        ):
            chosen.append(cand)
            used_matches.add(cand.sr_match_id)
            rec(idx + 1, profit + cand.profit_pct, chosen, used_matches)
            used_matches.remove(cand.sr_match_id)
            chosen.pop()
        rec(idx + 1, profit, chosen, used_matches)

    old_limit = sys.getrecursionlimit()
    sys.setrecursionlimit(max(old_limit, n + 100, 10000))
    try:
        rec(0, 0.0, [], set())
    finally:
        sys.setrecursionlimit(old_limit)
    best.sort(key=lambda o: (o.detected_at, o.opp_id))
    return best_profit, best


def _schedule_same_match_exact(
    opportunities: list[TimedOpportunity],
) -> tuple[float, list[TimedOpportunity]]:
    """Exact max-profit subset: takeable quotes, no lock overlap, one arb per match."""
    return _schedule_takeable_exact(opportunities, same_match_exclusion=True)


def _schedule_branch_and_bound(
    items: list[TimedOpportunity],
    *,
    same_match_exclusion: bool,
) -> tuple[float, list[TimedOpportunity]]:
    """Exact search used when the match bitmask would be too wide."""
    return _schedule_takeable_exact(items, same_match_exclusion=same_match_exclusion)


def _wis_solution_is_takeable(chosen: list[TimedOpportunity]) -> bool:
    return all(_quote_enterable(opp, chosen) for opp in chosen)


def schedule_max_profit(
    opportunities: list[TimedOpportunity],
    *,
    same_match_exclusion: bool = False,
) -> tuple[float, list[TimedOpportunity]]:
    """Best takeable sequence that maximises profit with one bankroll.

    Capital lock-up (`opportunity_interval`) still cannot overlap. Each arb
    can be entered only while its quote is showing. After a lock settles, a
    later arb is usable only if it is still showing then, or it appears later
    and is entered during its lifetime. ``same_match_exclusion`` is optional
    and off by default: one bankroll can take two arbs on the same match if
    the first has settled and the second is still takeable.
    """
    if not opportunities:
        return 0.0, []
    # A quote found after the modeled settlement has no remaining lock window.
    # It cannot be placed with the bankroll.
    open_opps = [
        o for o in opportunities
        if o.end_at > (o.found_at or o.detected_at)
    ]
    if not open_opps:
        return 0.0, []
    if same_match_exclusion:
        return _schedule_same_match_exact(open_opps)
    wis_profit, wis_chosen = _schedule_time_wis(open_opps)
    if _wis_solution_is_takeable(wis_chosen):
        wis_chosen.sort(key=lambda o: (o.detected_at, o.opp_id))
        return wis_profit, wis_chosen
    return _schedule_takeable_exact(open_opps, same_match_exclusion=False)


def achievable_profit_in_window(
    opportunities: list[TimedOpportunity],
    window_start: float,
    window_end: float,
    *,
    same_match_exclusion: bool = False,
) -> tuple[float, int, list[TimedOpportunity]]:
    inside = [
        o for o in opportunities
        if window_start <= (o.found_at or o.detected_at) <= window_end
    ]
    total, chosen = schedule_max_profit(inside, same_match_exclusion=same_match_exclusion)
    return total, len(chosen), chosen
