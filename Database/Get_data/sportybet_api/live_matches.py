"""
Live football match list for SportyBet — NO browser needed.

The Single View page fetches:
    https://www.sportybet.com/api/ng/factsCenter/commonThumbnailEvents?sportId=sr:sport:1&productId=1

It returns tournaments -> events with: eventId (sr:match:<id>), homeTeamName,
awayTeamName, playedSeconds ("21:29"), matchStatus ("H1"/"H2"...), estimateStartTime.

Used for LIVE TESTING: pick the freshest live match (smallest playedSeconds),
excluding SRL / simulated matches.  (The production upcoming-match flow is
FindMatch.run_FindMatch in UI_webscraping/General_Scraping/FindMatch.py.)
"""
from __future__ import annotations

import re
import time
import urllib.parse

API = ("https://www.sportybet.com/api/ng/factsCenter/commonThumbnailEvents"
       "?sportId=sr%3Asport%3A1&productId=1")
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")


def _clock_seconds(s):
    m = re.match(r"\s*(\d+):(\d+)", str(s or ""))
    if not m:
        return 10 ** 9
    return int(m.group(1)) * 60 + int(m.group(2))


def get_live_football_matches(timeout: int = 30):
    """Return a list of live football matches (dicts) from the SportyBet API."""
    try:
        from curl_cffi import requests as creq
        r = creq.get(API, headers={"User-Agent": UA, "Accept": "application/json"},
                     impersonate="chrome", timeout=timeout)
        if r.status_code != 200:
            print(f"[LIVE-LIST] api status {r.status_code}")
            return []
        j = r.json()
    except Exception as e:
        print(f"[LIVE-LIST] api error: {e}")
        return []
    out = []
    for t in (j.get("data") or []):
        tname = t.get("name") or ""
        for e in (t.get("events") or []):
            out.append({
                "eventId": e.get("eventId"),
                "match_id": str(e.get("eventId") or "").split(":")[-1],
                "home": e.get("homeTeamName"),
                "away": e.get("awayTeamName"),
                "playedSeconds": e.get("playedSeconds"),
                "matchStatus": e.get("matchStatus"),
                "period": e.get("period"),
                "est": e.get("estimateStartTime"),
                "tournament": tname,
                "category": t.get("categoryName"),
                # Coverage signal: the Sportradar match tracker (LMT widget) only
                # exists for BET_RADAR live feeds. BET_GENIUS matches show
                # "Match Not Covered" on the pitch and have no usable tracker data.
                "live_source": ((e.get("eventSource") or {}).get("liveSource") or {}).get("sourceType"),
            })
    return out


def is_srl(m: dict) -> bool:
    s = " ".join(str(x or "") for x in (m.get("home"), m.get("away"),
                                        m.get("tournament"), m.get("category"))).lower()
    return "srl" in s or "simulated" in s


def has_lmt_coverage(m: dict) -> bool:
    """True when the match has the Sportradar match tracker ('Match Not Covered' otherwise)."""
    return (m.get("live_source") or "") == "BET_RADAR"


def has_tracker_stats(m: dict) -> bool:
    """True when the gismo match coverage includes stats / the LMT pitch
    (coverage.hasstats).  'cornersonly' limited matches (e.g. Jordan women) show
    no pitch and only 11 markets -> skip them."""
    try:
        from Database.Get_data.sportybet_api import api_data
        mi = api_data.gismo("match_info", m.get("match_id")) or {}
        cov = (mi.get("match") or {}).get("coverage") or {}
        return bool(cov.get("hasstats"))
    except Exception as e:
        print(f"[LIVE-LIST] coverage check failed for {m.get('match_id')}: {e}")
        return False


def build_match_url(m: dict) -> str:
    mid = m.get("match_id")
    q = urllib.parse.quote
    cat = str(m.get("category") or "").replace(" ", "_")
    tour = str(m.get("tournament") or "").replace(" ", "_")
    home = str(m.get("home") or "").replace(" ", "_")
    away = str(m.get("away") or "").replace(" ", "_")
    return (f"https://www.sportybet.com/ng/sport/football/live/{q(cat)}/{q(tour)}/"
            f"{q(home)}_vs_{q(away)}/sr:match:{mid}/")


def pick_next_live_match(exclude_ids=(), require_stats_coverage: bool = True):
    """Freshest (most-recently-started) live, non-SRL, LMT-covered football match
    not excluded.  With require_stats_coverage (default) also requires the gismo
    coverage.hasstats flag (skips 'Match Not Covered' / limited 'cornersonly' matches)."""
    ex = {str(x) for x in exclude_ids}
    live = [m for m in get_live_football_matches()
            if m.get("playedSeconds") and not is_srl(m) and has_lmt_coverage(m)
            and m.get("match_id") not in ex]
    if not live:
        return None
    live.sort(key=lambda m: _clock_seconds(m.get("playedSeconds")))
    for cand in live:
        if require_stats_coverage and not has_tracker_stats(cand):
            print(f"[LIVE-LIST] skip {cand.get('match_id')} {cand.get('home')} vs {cand.get('away')} "
                  f"(limited coverage: hasstats=False)")
            continue
        pick = dict(cand)
        pick["url"] = build_match_url(pick)
        return pick
    return None
