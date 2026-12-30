"""
WhoScored (paid API, e.g. Apify) loader — the TOP of the hierarchy.

Not wired yet: no paid token in this environment. When it becomes available,
put the token in .env (e.g. WHOSCORED_APIFY_TOKEN) and implement the fetch here
returning the same footer keys as the other loaders:

    home_formation, away_formation,
    home_lineup, away_lineup, home_substitutes, away_substitutes,
    (optionally whoscored_* extras: average positions, shot maps, player ratings)

external_context tries this loader FIRST (rank 4) and its upgrade loop will
replace Sofascore / FBref / FotMob data as soon as this returns data.
"""
from __future__ import annotations


def load_whoscored_lineups(match_id, home_team: str = "", away_team: str = "") -> dict:
    # Placeholder until the paid API is configured.
    return {}
