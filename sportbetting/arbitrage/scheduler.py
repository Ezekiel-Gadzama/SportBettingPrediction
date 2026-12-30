"""Pick non-overlapping arbs when only one bankroll can be deployed at a time."""
from __future__ import annotations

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

    @classmethod
    def from_store_row(cls, row: dict) -> TimedOpportunity:
        start, end = opportunity_interval(
            float(row["detected_at"]),
            row.get("market_type") or "",
            row.get("board_key") or "",
            kickoff_ts_ms=row.get("start_ts_ms"),
        )
        return cls(
            opp_id=int(row["id"]),
            detected_at=start,
            end_at=end,
            profit_pct=float(row["profit_pct"]),
            books=row["books"],
            sr_match_id=str(row["sr_match_id"]),
            market_type=str(row.get("market_type") or ""),
            board_key=str(row.get("board_key") or ""),
        )


def _compatible(
    prev: TimedOpportunity,
    curr: TimedOpportunity,
    *,
    same_match_exclusion: bool,
) -> bool:
    if prev.end_at > curr.detected_at:
        return False
    if same_match_exclusion and prev.sr_match_id == curr.sr_match_id:
        return False
    return True


def schedule_max_profit(
    opportunities: list[TimedOpportunity],
    *,
    same_match_exclusion: bool = True,
) -> tuple[float, list[TimedOpportunity]]:
    if not opportunities:
        return 0.0, []
    ordered = sorted(opportunities, key=lambda o: (o.end_at, -o.profit_pct))
    n = len(ordered)
    dp = [0.0] * (n + 1)
    take = [False] * n

    for i in range(1, n + 1):
        curr = ordered[i - 1]
        best_prev = 0.0
        for j in range(i - 1, 0, -1):
            if _compatible(ordered[j - 1], curr, same_match_exclusion=same_match_exclusion):
                best_prev = dp[j]
                break
        with_curr = best_prev + curr.profit_pct
        without_curr = dp[i - 1]
        if with_curr >= without_curr:
            dp[i] = with_curr
            take[i - 1] = True
        else:
            dp[i] = without_curr

    chosen: list[TimedOpportunity] = []
    i = n
    while i > 0:
        if take[i - 1]:
            chosen.append(ordered[i - 1])
            curr = ordered[i - 1]
            j = i - 1
            while j > 0:
                if _compatible(ordered[j - 1], curr, same_match_exclusion=same_match_exclusion):
                    i = j
                    break
                j -= 1
            else:
                break
        else:
            i -= 1
    chosen.reverse()
    return dp[n], chosen


def achievable_profit_in_window(
    opportunities: list[TimedOpportunity],
    window_start: float,
    window_end: float,
    *,
    same_match_exclusion: bool = True,
) -> tuple[float, int, list[TimedOpportunity]]:
    inside = [
        o for o in opportunities
        if window_start <= o.detected_at <= window_end
    ]
    total, chosen = schedule_max_profit(inside, same_match_exclusion=same_match_exclusion)
    return total, len(chosen), chosen