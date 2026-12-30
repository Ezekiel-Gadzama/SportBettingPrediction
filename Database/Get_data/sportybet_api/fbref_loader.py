"""
FBref fallback loader (attempt only).

FBref currently answers our Chrome with Cloudflare's "Just a moment..."
interstitial (even with the cloned profile and the VPN exclusion), so this
loader attempts the search and returns {} while blocked, letting the chain fall
through to FotMob.

If FBref becomes reachable, the match-report page has lineups/formation tables
(div#lineups ...); implement the parse here and the chain will pick it up
automatically (external_context.fetch_external_context calls this second).
"""
from __future__ import annotations

import time
import urllib.parse

from Database.Get_data.sportybet_api.sofascore_loader import _connect


def load_fbref_lineups(match_id, home_team: str = "", away_team: str = "") -> dict:
    if not (home_team and away_team):
        return {}
    try:
        driver = _connect()
        from Database.Get_data.sportybet_api.cloudflare_utils import goto_with_clear
        ok = goto_with_clear(
            driver,
            "https://fbref.com/en/search/search.fcgi?search=" + urllib.parse.quote(home_team),
            timeout_s=35,
        )
        if not ok:
            print("[FBREF] blocked by Cloudflare challenge (waited + reloaded)")
            return {}
        title = (driver.title or "")
        print(f"[FBREF] page loaded: {title[:60]}")
        # TODO: parse FBref match report lineups when the site becomes reachable.
        return {}
    except Exception as e:
        print(f"[WARN] fbref loader: {type(e).__name__}: {e}")
        return {}
