"""Live data source ids, priorities, and level helpers for multi-source routing.

Odds are always SportyBet websocket only.  Score / clock / phase follow
level-dependent chains (see docs/SOURCE_ROUTING.md).  Nigeria VPN is assumed
for NG bookmakers in production; this module does not implement VPN logic.

``USE_LONDON_FALLBACK`` is for future split-tunnel (London egress) only; the
default Nigeria VPN path does not call London-only URLs.
"""
from __future__ import annotations

import os

from Database.Get_data.sportybet_api import source_breaker as sb

# --- source ids (also used in live_sources_used / logs) --------------------
SPORTRADAR_WS = "sportradar_ws"
GISMO = "gismo"
FLASHSCORE_PUSH = "flashscore_push"
FLASHSCORE = "flashscore"
MSPORT = "msport"
MOZZART = "mozzart"
BETWAY = "betway"
GOAL = "goal"
WINLINE = "winline"
LIVESCORE = "livescore"
BETGENIUS = "betgenius"
SPORTYBET = "sportybet"

# breaker keys (add keys in source_breaker.py)
BREAKER = {
    SPORTRADAR_WS: "sportradar_ws",
    GISMO: sb.GISMO,
    FLASHSCORE_PUSH: "flashscore_push",
    FLASHSCORE: sb.FLASHSCORE,
    MSPORT: "msport",
    MOZZART: "mozzart",
    BETWAY: sb.BETWAY,
    GOAL: sb.GOAL,
    WINLINE: sb.WINLINE,
    LIVESCORE: sb.LIVESCORE,
}

PUSH = {SPORTRADAR_WS, FLASHSCORE_PUSH, MSPORT, MOZZART, BETWAY, GOAL, WINLINE}
POLL = {GISMO, FLASHSCORE, LIVESCORE}

# Level 3-4: gismo_base (inlivescore or lmtsupport >= 3), not fs_driven
CHAIN_HIGH = (
    SPORTRADAR_WS,
    GISMO,
    FLASHSCORE_PUSH,
    FLASHSCORE,
    MSPORT,
    MOZZART,
    BETWAY,
    WINLINE,
    GOAL,
    LIVESCORE,
    BETGENIUS,
)

# Level 1-2: fs_driven or lmtsupport < 3 without inlivescore
CHAIN_LOW = (
    FLASHSCORE_PUSH,
    FLASHSCORE,
    MSPORT,
    MOZZART,
    BETWAY,
    WINLINE,
    GOAL,
    LIVESCORE,
    GISMO,
    BETGENIUS,
)

FRESH_SEC = 45.0
GOAL_EN_NG = "https://www.goal.com/en-ng"
MSPORT_LIVE_URL = (
    "https://www.msport.com/api/ng/facts-center/query/frontend/live-matches"
    "?sportId=sr:sport:1"
)
BETWAY_LIVEINPLAY_URL = (
    "https://feeds-roa2.betwayafrica.com/br/_apis/sport/v1/BetBook/LiveInPlay/"
    "?countryCode=NG&sportId=soccer&Skip=0&Take=40&cultureCode=en-US"
    "&isEsport=false&boostedOnly=false"
)

# Future split-tunnel only (London egress). Off by default on Nigeria VPN.
USE_LONDON_FALLBACK = os.environ.get("SOURCE_USE_LONDON_FALLBACK", "").lower() in (
    "1", "true", "yes",
)
LONDON_FALLBACK_URLS = {
    "betano": "https://www.betano.co.uk/",
    "espn_scoreboard": (
        "https://site.api.espn.com/apis/site/v2/sports/soccer/all/scoreboard"
    ),
}


def london_fallback_url(
    kind: str, *, primary_failed: bool, breaker_key: str | None = None,
) -> str | None:
    """Return a London-only URL when enabled and the primary path failed."""
    if not USE_LONDON_FALLBACK or not primary_failed:
        return None
    if breaker_key and sb.blocked(breaker_key):
        return None
    return LONDON_FALLBACK_URLS.get(kind)


def gismo_base(coverage: dict) -> bool:
    cov = coverage or {}
    return bool(cov.get("inlivescore") or int(cov.get("lmtsupport") or 0) >= 3)


def fs_driven(coverage: dict, *, gismo_lost: bool = False) -> bool:
    return not gismo_base(coverage) or gismo_lost


def score_clock_chain(*, gismo_base_level: bool, gismo_lost: bool) -> tuple[str, ...]:
    """Ordered sources for score / clock / phase writers."""
    if gismo_base_level and not gismo_lost:
        return CHAIN_HIGH
    return CHAIN_LOW


def coverage_level(coverage: dict) -> int:
    return int((coverage or {}).get("lmtsupport") or 0)


def is_push(source: str) -> bool:
    return source in PUSH


def breaker_key(source: str) -> str | None:
    return BREAKER.get(source)