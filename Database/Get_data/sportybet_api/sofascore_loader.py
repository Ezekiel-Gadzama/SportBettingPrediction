"""
Sofascore enrichment via a dedicated headless Chrome using the cloned default
Chrome profile.

Why this instead of plain HTTP (datafc): Sofascore is behind Cloudflare Turnstile.
A plain HTTP client (curl_cffi / datafc) gets 403 "challenge". A headless Chrome
with the cloned default profile (cookies/history) passes, and exposes the
same-origin API at https://www.sofascore.com/api/v1/...
(api.sofascore.com is Forbidden).

The Chrome runs on CDP 127.0.0.1:9345 with
    --user-data-dir=C:\\Users\\Ezekiel\\AppData\\Local\\SportBettingChromeClone
    --headless=new --remote-debugging-port=9345
One Chrome serves all matches: we reuse the same tab and fetch() from its page
context (no tab stealing, no per-match browser).

load_external_lineups(match_id, home_team, away_team) returns a dict of
static-footer keys (formations, lineups, substitutes, average positions,
shotmap, substitutions) — or {} when Sofascore has no data for the match.
"""
from __future__ import annotations

import json
import os
import subprocess
import time
import unicodedata
import urllib.parse
import urllib.request
from pathlib import Path

CDP_ADDRESS = "127.0.0.1:9345"
CDP_PORT = 9345
CLONE_DIR = r"C:\Users\Ezekiel\AppData\Local\SportBettingChromeClone"
CHROME_EXE = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
BASE = "https://www.sofascore.com"


# --------------------------------------------------------------------------- #
# Chrome / CDP plumbing
# --------------------------------------------------------------------------- #
def _ensure_env():
    """Selenium needs a writable temp dir/cache in this sandbox (same as login.py)."""
    root = Path(__file__).resolve().parents[3]
    os.environ.setdefault("TMP", str(root / ".selenium_tmp"))
    os.environ.setdefault("TEMP", str(root / ".selenium_tmp"))
    os.environ.setdefault("SE_CACHE_PATH", str(root / ".selenium_cache"))


def _cdp_alive() -> bool:
    try:
        with urllib.request.urlopen(f"http://{CDP_ADDRESS}/json/version", timeout=3) as r:
            return r.status == 200
    except Exception:
        return False


def ensure_sofascore_chrome(wait_s: int = 40) -> bool:
    """Make sure the dedicated headless (cloned-profile) Chrome is on CDP 9345."""
    if _cdp_alive():
        return True
    if not Path(CHROME_EXE).exists() or not Path(CLONE_DIR).exists():
        return False
    args = [
        CHROME_EXE,
        f"--user-data-dir={CLONE_DIR}",
        f"--remote-debugging-port={CDP_PORT}",
        "--headless=new",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-gpu",
        "--disable-blink-features=AutomationControlled",
    ]
    try:
        subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as e:
        print(f"[WARN] could not start sofascore chrome: {e}")
        return False
    for _ in range(wait_s):
        time.sleep(1)
        if _cdp_alive():
            return True
    return False


def _connect():
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options

    opts = Options()
    opts.add_experimental_option("debuggerAddress", CDP_ADDRESS)
    return webdriver.Chrome(options=opts)


def _api(driver, path: str, _retry: bool = True):
    """fetch() a same-origin Sofascore API path from the browser page context.

    On a Cloudflare 403 "challenge" it reloads the site (try_clear) and retries once.
    """
    js = (
        "var done=arguments[arguments.length-1];"
        "fetch('https://www.sofascore.com" + path + "',{headers:{accept:'application/json'}})"
        ".then(function(r){return r.text();})"
        ".then(function(t){done(t);})"
        ".catch(function(e){done('ERR '+e);});"
    )
    t = driver.execute_async_script(js)
    try:
        j = json.loads(t)
    except Exception:
        return None
    if _retry and isinstance(j, dict) and ((j.get("error") or {}).get("reason") == "challenge"):
        try:
            from Database.Get_data.sportybet_api.cloudflare_utils import try_clear
            print("[SOFASCORE] api challenge -> reloading page to try clearing")
            if try_clear(driver):
                return _api(driver, path, _retry=False)
        except Exception:
            pass
    return j


# --------------------------------------------------------------------------- #
# Parsers
# --------------------------------------------------------------------------- #
def _norm(s: str) -> str:
    """Lowercase, strip accents (RC Arbaâ -> rc arbaa) and collapse punctuation."""
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return " ".join(s.lower().replace("-", " ").split())


def _sim(a: str, b: str) -> float:
    """Fuzzy similarity 0..1 between two (normalised) team names."""
    from difflib import SequenceMatcher

    a, b = _norm(a), _norm(b)
    if not a or not b:
        return 0.0
    if a in b or b in a:
        return 1.0
    return SequenceMatcher(None, a, b).ratio()


def _name_score(e: dict, home: str, away: str) -> float:
    """Best similarity for an event name ('A - B' or 'B - A') vs (home, away)."""
    nm = e.get("name") or ""
    parts = [p.strip() for p in nm.split(" - ")]
    if len(parts) != 2:
        return 0.0
    s1 = min(_sim(home, parts[0]), _sim(away, parts[1]))
    s2 = min(_sim(home, parts[1]), _sim(away, parts[0]))
    return max(s1, s2)


def _event_score(e: dict, home: str, away: str) -> float:
    """Score an event object from the live list (homeTeam/awayTeam) or search."""
    h = (e.get("homeTeam") or {}).get("name") or ""
    a = (e.get("awayTeam") or {}).get("name") or ""
    if h and a:
        return max(min(_sim(home, h), _sim(away, a)),
                   min(_sim(home, a), _sim(away, h)))
    return _name_score(e, home, away)


def _find_event(driver, home: str, away: str):
    q = urllib.parse.quote(f"{home} {away}")
    j = _api(driver, f"/api/v1/search/all?q={q}") or {}
    cands = []
    for r in (j.get("results") or []):
        if r.get("type") != "event":
            continue
        e = r.get("entity") or {}
        # SportyBet abbreviates ("Buriram" / "Bangkok Utd") -> fuzzy match.
        if _name_score(e, home, away) >= 0.55:
            cands.append(e)
    if not cands:
        # Search returns 0 for abbreviated two-team queries ("Buriram Bangkok Utd").
        # Fall back to the live-events list, which has homeTeam/awayTeam names.
        live = _api(driver, "/api/v1/sport/football/events/live") or {}
        for e in (live.get("events") or []):
            if _event_score(e, home, away) >= 0.55:
                cands.append(e)
    if not cands:
        return None
    now = time.time()
    # In normal use we're called while the match is live / just finished, so the
    # event start is within a few hours of now. Prefer that window (avoids picking
    # other competitions or future fixtures that share the same team names).
    window = [e for e in cands if now - 8 * 3600 <= (e.get("startTimestamp") or 0) <= now + 2 * 3600]
    if window:
        window.sort(key=lambda e: (-_name_score(e, home, away), abs((e.get("startTimestamp") or 0) - now)))
        return window[0]
    # Fallback: best name match among already-started events (avoid future fixtures).
    started = [e for e in cands if (e.get("startTimestamp") or 0) <= now + 3600]
    if started:
        started.sort(key=lambda e: (-_name_score(e, home, away), e.get("startTimestamp") or 0))
        return started[0]
    cands.sort(key=lambda e: (-_name_score(e, home, away), e.get("startTimestamp") or 0))
    return cands[0]


def _players_json(players, subs=False):
    arr = []
    for p in players:
        if bool(p.get("substitute")) != subs:
            continue
        arr.append({
            "name": (p.get("player") or {}).get("name"),
            "no": p.get("shirtNumber"),
            "pos": p.get("position"),
        })
    return json.dumps(arr, ensure_ascii=False)


def _parse_lineups(lu: dict) -> dict:
    out = {}
    for side in ("home", "away"):
        sd = lu.get(side) or {}
        if sd.get("formation"):
            out[f"{side}_formation"] = sd.get("formation")
        players = sd.get("players") or []
        out[f"{side}_lineup"] = _players_json(players, subs=False)
        out[f"{side}_substitutes"] = _players_json(players, subs=True)
    return out


def _parse_average_positions(ap: dict) -> dict:
    out = {}
    for side in ("home", "away"):
        items = ap.get(side) or []
        arr = [{
            "name": (it.get("player") or {}).get("name"),
            "x": it.get("averageX"),
            "y": it.get("averageY"),
        } for it in items]
        out[f"{side}_average_positions"] = json.dumps(arr, ensure_ascii=False)
    return out


def _parse_shotmap(sm: dict) -> dict:
    arr = []
    for s in (sm.get("shotmap") or []):
        pc = s.get("playerCoordinates") or {}
        arr.append({
            "player": (s.get("player") or {}).get("name"),
            "minute": s.get("time"),
            "isHome": s.get("isHome"),
            "shotType": s.get("shotType"),
            "situation": s.get("situation"),
            "x": pc.get("x"),
            "y": pc.get("y"),
            "xg": s.get("xg"),
            "bodyPart": s.get("bodyPart"),
        })
    return {"sofascore_shotmap": json.dumps(arr, ensure_ascii=False)}


def _parse_substitutions(inc: dict) -> dict:
    arr = []
    for i in (inc.get("incidents") or []):
        if i.get("incidentType") != "substitution":
            continue
        arr.append({
            "minute": i.get("time"),
            "isHome": i.get("isHome"),
            "in": (i.get("playerIn") or {}).get("name"),
            "out": (i.get("playerOut") or {}).get("name"),
        })
    return {"sofascore_substitutions": json.dumps(arr, ensure_ascii=False)}


# --------------------------------------------------------------------------- #
# Public entry point (used by scrape_live_match.load_external_lineups)
# --------------------------------------------------------------------------- #
def load_external_lineups(match_id, home_team: str = "", away_team: str = "") -> dict:
    """Fetch Sofascore match context for (home_team, away_team).

    Returns {} when Sofascore has no data (e.g. U20 cup matches) or the
    dedicated Chrome is unavailable.
    """
    result: dict = {}
    if not (home_team and away_team):
        return result
    _ensure_env()
    try:
        if not ensure_sofascore_chrome():
            print("[WARN] sofascore chrome not available on CDP 9345")
            return result
        driver = _connect()
        # The fetch() calls are same-origin: if another loader navigated this
        # shared tab (e.g. FotMob), come back to sofascore.com first.
        try:
            if "sofascore.com" not in (driver.current_url or ""):
                driver.get("https://www.sofascore.com/")
                time.sleep(5)
        except Exception:
            pass
        ev = _find_event(driver, home_team, away_team)
        if not ev:
            print(f"[SOFASCORE] no event found for {home_team} vs {away_team}")
            return result
        eid = ev.get("id")
        result["sofascore_event_id"] = eid
        result["sofascore_match"] = ev.get("name") or ""
        print(f"[SOFASCORE] event {eid} {ev.get('name')}")

        lu = _api(driver, f"/api/v1/event/{eid}/lineups") or {}
        if isinstance(lu, dict) and lu.get("home") and not lu.get("error"):
            result.update(_parse_lineups(lu))
            print(f"[SOFASCORE] lineups: home={result.get('home_formation')} away={result.get('away_formation')}")
        else:
            print(f"[SOFASCORE] no lineups for event {eid}")

        ap = _api(driver, f"/api/v1/event/{eid}/average-positions") or {}
        if isinstance(ap, dict) and ap.get("home") and not ap.get("error"):
            result.update(_parse_average_positions(ap))

        sm = _api(driver, f"/api/v1/event/{eid}/shotmap") or {}
        if isinstance(sm, dict) and sm.get("shotmap"):
            result.update(_parse_shotmap(sm))

        inc = _api(driver, f"/api/v1/event/{eid}/incidents") or {}
        if isinstance(inc, dict) and inc.get("incidents"):
            result.update(_parse_substitutions(inc))
    except Exception as e:
        print(f"[WARN] sofascore loader: {type(e).__name__}: {e}")
    return result


def refresh_sofascore_session() -> bool:
    """Reload sofascore.com in the cloned Chrome to try to clear a Cloudflare challenge.

    Called before a Sofascore retry when it was previously blocked (403 'challenge').
    """
    _ensure_env()
    try:
        if not ensure_sofascore_chrome():
            return False
        d = _connect()
        d.get("https://www.sofascore.com/")
        time.sleep(6)
        return True
    except Exception as e:
        print(f"[WARN] sofascore refresh: {e}")
        return False
