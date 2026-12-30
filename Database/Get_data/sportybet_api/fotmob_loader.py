"""
FotMob fallback loader for line-ups / formations / substitutes.

FotMob's JSON API (www.fotmob.com/api/data/matchDetails) answers 403
{"code":"TURNSTILE_SILENT"} to plain requests. But the match page HTML
(https://www.fotmob.com/match/<id>) embeds the same data in
<script id="__NEXT_DATA__"> -> props.pageProps.content.

We already have a cloned-profile Chrome on CDP 9345 (used for Sofascore); we
navigate its single tab to the FotMob match page and read __NEXT_DATA__.

Match-id lookup uses the (unprotected) search endpoint
    https://apigw.fotmob.com/searchapi/suggest?term=<team>
"""
from __future__ import annotations

import json
import time
import urllib.parse
from datetime import datetime, timezone

from Database.Get_data.sportybet_api.sofascore_loader import _connect, _norm, _sim

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")


# --------------------------------------------------------------------------- #
# Match id lookup
# --------------------------------------------------------------------------- #
def _search_options(term: str):
    try:
        from curl_cffi import requests as creq
    except Exception:
        return []
    try:
        r = creq.get(
            "https://apigw.fotmob.com/searchapi/suggest?term=" + urllib.parse.quote(term),
            headers={"User-Agent": UA, "Accept": "application/json"},
            impersonate="chrome", timeout=30,
        )
        if r.status_code != 200:
            return []
        j = r.json()
    except Exception:
        return []
    out = []
    for m in (j.get("matchSuggest") or []):
        for o in (m.get("options") or []):
            p = o.get("payload") or {}
            if p.get("id"):
                out.append(p)
    return out


def _to_epoch(s: str):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def find_fotmob_match(home: str, away: str):
    """Return the FotMob payload ({id, homeName, awayName, matchDate, ...}) or None."""
    cands = {}
    for term in (home, away, f"{home} {away}"):
        for p in _search_options(term):
            sc = max(
                min(_sim(home, p.get("homeName", "")), _sim(away, p.get("awayName", ""))),
                min(_sim(home, p.get("awayName", "")), _sim(away, p.get("homeName", ""))),
            )
            if sc >= 0.55:
                cands[p["id"]] = (sc, p)
    if not cands:
        return None
    now = time.time()
    in_window = []
    for sc, p in cands.values():
        ts = _to_epoch(p.get("matchDate"))
        if ts and now - 8 * 3600 <= ts <= now + 2 * 3600:
            in_window.append((sc, p))
    pool = in_window or list(cands.values())
    pool.sort(key=lambda t: -t[0])
    return pool[0][1]


# --------------------------------------------------------------------------- #
# Page parse (__NEXT_DATA__)
# --------------------------------------------------------------------------- #
def _players(players):
    out = []
    for p in players or []:
        out.append({
            "name": p.get("name"),
            "no": p.get("shirtNumber"),
            "pos": p.get("positionId"),
        })
    return json.dumps(out, ensure_ascii=False)


def _parse_content(content: dict, mid) -> dict:
    out = {}
    lu = content.get("lineup") or {}
    for side, key in (("home", "homeTeam"), ("away", "awayTeam")):
        sd = lu.get(key) or {}
        if sd.get("formation"):
            out[f"{side}_formation"] = sd.get("formation")
        if sd.get("starters"):
            out[f"{side}_lineup"] = _players(sd.get("starters"))
        if sd.get("subs"):
            out[f"{side}_substitutes"] = _players(sd.get("subs"))
    out["fotmob_match_id"] = mid
    return out


def load_fotmob_lineups(match_id, home_team: str = "", away_team: str = "") -> dict:
    """Fetch FotMob lineups for (home_team, away_team). Returns {} if unavailable."""
    result = {}
    if not (home_team and away_team):
        return result
    try:
        p = find_fotmob_match(home_team, away_team)
        if not p:
            print(f"[FOTMOB] no match found for {home_team} vs {away_team}")
            return result
        mid = p.get("id")
        print(f"[FOTMOB] match {mid} {p.get('homeName')} - {p.get('awayName')}")
        driver = _connect()
        driver.get(f"https://www.fotmob.com/match/{mid}")
        time.sleep(6)
        raw = driver.execute_script(
            "var e=document.getElementById('__NEXT_DATA__'); return e ? e.textContent : null;")
        if not raw:
            print(f"[FOTMOB] no __NEXT_DATA__ for match {mid}")
            return result
        j = json.loads(raw)
        content = (j.get("props") or {}).get("pageProps", {}).get("content") or {}
        out = _parse_content(content, mid)
        if out.get("home_lineup") or out.get("home_formation"):
            result.update(out)
            result["lineup_source"] = "fotmob"
            print(f"[FOTMOB] lineup: home={out.get('home_formation')} away={out.get('away_formation')}")
        else:
            print(f"[FOTMOB] page for match {mid} has no lineup data")
    except Exception as e:
        print(f"[WARN] fotmob loader: {type(e).__name__}: {e}")
    return result
