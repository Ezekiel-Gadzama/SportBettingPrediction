"""Classic dutching / arbitrage implied-probability sum."""
from __future__ import annotations

from dataclasses import dataclass

from sportbetting.core.models import OutcomeOdds


@dataclass(frozen=True)
class ArbMathResult:
    implied_sum: float
    profit_pct: float
    stakes_pct: dict[str, float]


def implied_sum(best: dict[str, OutcomeOdds]) -> float:
    return sum(1.0 / q.decimal_odds for q in best.values())


def profit_margin(implied: float) -> float:
    """Return profit as fraction of stake (0.02 = 2%)."""
    if implied <= 0:
        return 0.0
    return max(0.0, 1.0 - implied)


def optimal_stake_shares(best: dict[str, OutcomeOdds]) -> dict[str, float]:
    """Stake fraction per outcome key so total return is equal (sum shares = 1)."""
    inv = {k: 1.0 / q.decimal_odds for k, q in best.items()}
    s = sum(inv.values())
    if s <= 0:
        return {}
    return {k: v / s for k, v in inv.items()}


def evaluate(best: dict[str, OutcomeOdds]) -> ArbMathResult | None:
    if len(best) < 2:
        return None
    imp = implied_sum(best)
    if imp >= 1.0:
        return None
    return ArbMathResult(
        implied_sum=imp,
        profit_pct=profit_margin(imp) * 100.0,
        stakes_pct=optimal_stake_shares(best),
    )