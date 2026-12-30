"""Market settlement times for schedule-aware arb analysis.

Every fixed-outcome market settles at an **absolute instant anchored to
kickoff**, independent of when the arb is detected::

    settle_ts   = kickoff_ts + settle_offset(market)
    remaining   = max(0, settle_ts - now)

That is what makes it "intelligent": a live match caught at minute 60 has
~1h left on a full-match market (2h offset - 1h already elapsed), while a
1st-half market in that same match has already settled (0 left).

Settle offsets (from kickoff), football:
  * full-match markets  -> 2h  (45' + 15' HT + 45' + stoppage, safe)
  * 1st-half markets    -> 1h  (45' + stoppage + HT buffer, safe)
  * 2nd-half markets    -> 2h  (they settle at full time, same as full-match)
"""
from __future__ import annotations

import re

# Settle offsets from kickoff (seconds), including typical stoppage time.
# Extra time (cup/knockout 2x15') is deliberately NOT included: an arb is
# settled at 90'+stoppage, and extra-time outcomes are a separate market.
FIRST_HALF_SEC = 45 * 60 + 5 * 60    # 50'  (45' + ~5' stoppage)
FULL_MATCH_SEC = 90 * 60 + 10 * 60   # 100' (90' + ~10' stoppage)
SECOND_HALF_SEC = FULL_MATCH_SEC     # 2nd half settles at full time
TIME_WINDOW_BUFFER_SEC = 2 * 60      # +2' buffer after a "goal in X-Y min" window

# canonical market_type -> settle offset from kickoff (seconds)
_SETTLE_OFFSET: dict[str, float] = {
    # full match
    "1x2": FULL_MATCH_SEC,
    "double_chance": FULL_MATCH_SEC,
    "draw_no_bet": FULL_MATCH_SEC,
    "both_teams_score": FULL_MATCH_SEC,
    "odd_even": FULL_MATCH_SEC,
    "total_goals": FULL_MATCH_SEC,
    "european_handicap": FULL_MATCH_SEC,
    "asian_handicap": FULL_MATCH_SEC,
    "home_total_goals": FULL_MATCH_SEC,
    "away_total_goals": FULL_MATCH_SEC,
    "ht_ft": FULL_MATCH_SEC,
    # 1st half
    "1st_half_1x2": FIRST_HALF_SEC,
    "1st_half_double_chance": FIRST_HALF_SEC,
    "1st_half_total_goals": FIRST_HALF_SEC,
    "1st_half_odd_even": FIRST_HALF_SEC,
    "1st_half_both_teams_score": FIRST_HALF_SEC,
    # 2nd half
    "2nd_half_1x2": SECOND_HALF_SEC,
    "2nd_half_both_teams_score": SECOND_HALF_SEC,
}

# time-window markets: "goal in 21-30 min", "goal between 21 and 30", etc.
_WINDOW_RE = re.compile(r"(?:between|from)?\s*(\d{1,3})\s*(?:-|to|and)\s*(\d{1,3})", re.I)
_TIME_RE = re.compile(r"(?:minute|min)s?\b", re.I)


def settle_offset_seconds(
    market_type: str,
    board_key: str = "",
    specifier: dict | None = None,
) -> float:
    """Seconds after kickoff at which the market's outcome is known.

    Anchored to kickoff, so a live match caught at minute 60 has ~1h left on a
    full-match market and 0 left on a 1st-half market.
    """
    mt = (market_type or "").strip().lower()
    bk = (board_key or "").lower()
    if mt in _SETTLE_OFFSET:
        return float(_SETTLE_OFFSET[mt])

    # time-window market (e.g. "goal in 21-30 min") -> settle at window end + buffer
    spec = (specifier or {})
    blob = " ".join(f"{k}={v}" for k, v in spec.items())
    if _TIME_RE.search(mt) or _TIME_RE.search(bk) or _TIME_RE.search(blob):
        m = _WINDOW_RE.search(mt) or _WINDOW_RE.search(bk) or _WINDOW_RE.search(blob)
        if m:
            return int(m.group(2)) * 60 + TIME_WINDOW_BUFFER_SEC

    if "1st_half" in bk or "1st_half" in mt or mt.startswith("1st_half"):
        return float(FIRST_HALF_SEC)
    if "2nd_half" in bk or "2nd_half" in mt or mt.startswith("2nd_half"):
        return float(SECOND_HALF_SEC)
    return float(FULL_MATCH_SEC)


def remaining_seconds(
    now: float,
    market_type: str,
    board_key: str = "",
    kickoff_ts_ms: int | None = None,
    played_seconds: int | None = None,
    specifier: dict | None = None,
) -> float:
    """Seconds until the market settles, computed from the current match clock.

    Uses kickoff when known; otherwise infers kickoff from ``played_seconds``.
    """
    offset = settle_offset_seconds(market_type, board_key, specifier)
    if kickoff_ts_ms:
        settle = float(kickoff_ts_ms) / 1000.0 + offset
    elif played_seconds is not None:
        settle = (now - played_seconds) + offset
    else:
        settle = now + offset
    return max(0.0, settle - now)


# Backward-compatible alias (old name was "lock duration").
def lock_duration_seconds(market_type: str, board_key: str = "") -> float:
    return settle_offset_seconds(market_type, board_key)


def opportunity_interval(
    detected_at: float,
    market_type: str,
    board_key: str = "",
    kickoff_ts_ms: int | None = None,
) -> tuple[float, float]:
    """(start, end) epoch seconds capital is tied up.

    Settlement is anchored to **kickoff + settle_offset** (absolute).  The lock
    *starts* at kickoff for a prematch bet (capital isn't tied up before the
    match), and at ``detected_at`` for a live bet.  So:

      * prematch found 1h before kickoff  -> 2h lock (the match length)
      * live found at minute 60           -> 2h - 1h = 1h lock
    """
    offset = settle_offset_seconds(market_type, board_key)
    if kickoff_ts_ms:
        kickoff = float(kickoff_ts_ms) / 1000.0
        lock_start = max(detected_at, kickoff)
        settle = max(kickoff + offset, lock_start)
        return lock_start, settle
    return detected_at, detected_at + offset
