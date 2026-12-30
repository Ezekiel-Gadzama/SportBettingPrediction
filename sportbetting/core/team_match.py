"""Fixture identity helpers — match team names across bookmaker label styles."""
from __future__ import annotations

import re
from difflib import SequenceMatcher


def norm_team_name(name: str) -> str:
    s = (name or "").strip().lower()
    s = re.sub(r"\s+", " ", s)
    # Strip common suffix noise without over-normalizing (FC, Utd, …).
    s = re.sub(r"\b(fc|cf|sc|afc|u23|u21)\b\.?", "", s)
    return " ".join(s.split())


def team_name_similarity(x: str, y: str) -> float:
    x, y = norm_team_name(x), norm_team_name(y)
    if not x or not y:
        return 0.0
    if x == y:
        return 1.0
    base = SequenceMatcher(None, x, y).ratio()
    shorter, longer = (x, y) if len(x) <= len(y) else (y, x)
    if len(shorter) >= 4 and shorter in longer:
        return max(base, 0.92)
    return base


def same_fixture_teams(
    home_a: str,
    away_a: str,
    home_b: str,
    away_b: str,
    *,
    threshold: float = 0.84,
    allow_swap: bool = True,
) -> bool:
    """True if both sides refer to the same kickoff (order or swapped)."""
    dh = team_name_similarity(home_a, home_b)
    da = team_name_similarity(away_a, away_b)
    if dh >= threshold and da >= threshold:
        return True
    if not allow_swap:
        return False
    sh = team_name_similarity(home_a, away_b)
    sa = team_name_similarity(away_a, home_b)
    return sh >= threshold and sa >= threshold


def start_within_ms(
    a_ms: int | None,
    b_ms: int | None,
    *,
    tolerance_ms: int = 90 * 60 * 1000,
) -> bool:
    if a_ms is None or b_ms is None:
        return True  # unknown kickoff — do not reject on time alone
    return abs(int(a_ms) - int(b_ms)) <= tolerance_ms