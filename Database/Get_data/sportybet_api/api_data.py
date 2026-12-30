"""API-only SportyBet live snapshot (factsCenter + Sportradar LMT "gismo").

Prototype replacement for the Chrome DOM scraper.  No Selenium, no Chrome.

What maps 1:1 to the current scraper CSV (verified against match 75186258,
see _probe/api_parity/PARITY_REPORT.md):

  * every currently-offered odds column   <- factsCenter/event -> data.markets
        (recompute  implied = (1/odds) / sum(1/odds of the same market+specifier),
         exactly like scrape_data.extract_all_market_odds)
  * the 15 LMT team-stat fields            <- gismo match_detailsextended.values
  * attempts (goal attempts)                <- gismo ...values['goalattempts']
  * match clock / period / score / teams    <- factsCenter/event (playedSeconds,
        matchStatus, setScore, homeTeamName, awayTeamName) + gismo match_info
  * timeline event rows                     <- gismo match_timeline.data.events
        (same minute/name/team; 44/44 of the CSV event rows reproduced)
  * situation_team / situation_zone         <- gismo match_timeline ...
        events[type=='matchsituation'] {team, situation}
        (zone map: safe->Ball Safe, dangerous->Dangerous Attack,
                   attack->Attacking, possession->Possession)
        -- candidate mapping, not yet confirmed 1:1 (see parity report)
  * home_/away_dangerous_attack_pct, home_/away_avg_min_per_attack and the
    conversion rates are DERIVED (see derive_situation_metrics /
    derive_conversion_rates) from stats_match_situation + goalattempts; they
    reproduce the CSV values at the snapshot.  NOTE: the gismo
    `dangerousattackpercentage` value is a different metric and NOT the CSV's
    dangerous_attack_pct.
  * win_prob_home/draw/away                 <- gismo match_markets market 1
        outcome `probability` * 100 rounded (DOM log [WINPROB] 21/26/53 ==
        round(21.27/25.86/52.87) at HT).  The earlier CSV 22/25/53 was the
        previous enrichment's cached value.
  * home_/away_form_pct                    <- derived from gismo stats_match_form:
        points of the FIRST FIVE W/D/L entries / 15 * 100 (home 27 %, away 100 %
        matched the DOM [FORM] log line).
  * h2h previous meetings                  <- gismo
        stats_team_versusrecent/<team1_uid>/<team2_uid> (via match_info
        teams.*.uid); 2 meetings found for this match.

What is NOT available from the API for this match:

  * ball_x / ball_y / ball_x_pct / ball_y_pct
        the gismo ballcoordinates event is an empty list (coverage.ballspotting
        is false) and timeline events carry no X/Y for this match.
  * lineups/formations - gismo match_lineup / match_squads are empty
        (coverage.lineup == 0).
  * home_/away_ball_possession - gismo match_detailsextended has no
        possession value for this match (the DOM shows '-' too).
  * recent_form text (DOM string), latest_event overlay fields.

Known caveats
-------------
* factsCenter/event rate-limits aggressive polling (bizCode 19411,
  "Rate limit exceeded ...").  Poll politely (>= a few seconds) and back off.
* the gismo ?T= token must be appended RAW (do NOT urlencode it), token TTL ~24h.
* factsCenter/event needs no login; the gismo token comes from the public
  licensing endpoint bound to Referer https://www.sportybet.com/.
* the sportradar endpoints must be called with the stdlib (http.client / urllib),
  not curl_cffi.

Run:  venv\\Scripts\\python.exe -m Database.Get_data.sportybet_api.api_data 75186258

Live odds push: see Database/Get_data/sportybet_api/odds_socket.py — the page's own
socket.io (EIO3) GROUP subscription for real-time odds; the socket is
change-driven (~30 s quiet, bursts), arriving 0.5-2 s after the payload
timestamp.  Use factsCenter/event only for on-demand snapshots (rate-limited).
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import io
import json
import re
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CACHE_DIR = ROOT / ".cache"
TOKEN_CACHE = CACHE_DIR / "gismo_token.json"

API = "https://www.sportybet.com/api/ng"
CLIENT_ID = "638846b93b23ecfc94ce1a6d45b1dbe6"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")
BASE_H = {
    "accept-language": "en", "clientid": "web", "operid": "2", "platform": "web",
    "Origin": "https://www.sportybet.com", "Referer": "https://www.sportybet.com/ng/",
    "Accept": "application/json, text/plain, */*",
}
GISMO_H = {"User-Agent": UA, "Accept": "application/json, text/plain, */*",
           "Referer": "https://www.sportybet.com/"}

# --- AES (pycryptodome lives in _probe/api_login/pylibs of this project; or pip install pycryptodome)
try:
    from Crypto.Cipher import AES
    from Crypto.Util.Padding import unpad
except ImportError:  # pragma: no cover - environment fallback
    sys.path.insert(0, str(ROOT / "_probe" / "api_login" / "pylibs"))
    from Crypto.Cipher import AES
    from Crypto.Util.Padding import unpad

# ---------------------------------------------------------------- stat mapping
# gismo match_detailsextended.values keys -> CSV stat suffix (home_/away_ prefix
# is added by the caller).  Verified exact for 15/15 fields at HT of 75186258.
STAT_IDS = {
    "40": "yellow_cards",
    "50": "red_cards",
    "60": "substitutions",
    "120": "free_kicks",
    "121": "goal_kicks",
    "122": "throw_ins",
    "123": "offsides",
    "124": "corner_kicks",
    "125": "shots_on_target",
    "126": "shots_off_target",
    "127": "saves",
    "129": "fouls",
    "158": "injuries",
    "171": "shots_blocked",
    "goalattempts": "attempts",
    # possession (110) only exists on higher-coverage matches (Championship yes,
    # National League North no).  parse_stats only emits it when present.
    "110": "ball_possession",
}
# 1029 "Dangerous Attack" holds the dangerous-attack COUNT.
DANGEROUS_ATTACK_ID = "1029"
# NB: 1126 "Attack", 1030 "Ball Safe", 1129? etc. the *percentage* values
# (dangerousattackpercentage etc.) are NOT the DOM "Time in dangerous attack"
# figure, so they are deliberately not mapped to *_dangerous_attack_pct.

SITUATION_ZONE_MAP = {
    "safe": "Ball Safe",
    "dangerous": "Dangerous Attack",
    "attack": "Attacking",
    "possession": "Possession",
}

# gismo timeline event types that are metadata / UI-only (the DOM timeline does
# not show them; the scraper's events CSV contains the other 44 rows exactly).
TIMELINE_SKIP_TYPES = {
    "possible_event", "players_on_pitch", "match_about_to_start", "match_started",
    "periodstart", "periodscore", "injurytimeshown", "possession", "matchsituation",
    "ballcoordinates", "currentperiod", "match_ended", "match_end", "periodend",
}


def _utcnow():
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------- factsCenter
def _session():
    from curl_cffi import requests as creq
    return creq.Session(impersonate="chrome")


def _fc_get(session, path, params=None, timeout=60):
    p = dict(params or {})
    p.setdefault("_t", int(time.time() * 1000))
    r = session.get(API + path, params=p, headers=BASE_H, timeout=timeout)
    if r.status_code in (403, 429):         # refused (CloudFront block page or JSON): source_breaker stops all calls
        raise RuntimeError(f"factsCenter {path}: HTTP {r.status_code} refused")
    try:
        j = r.json()
    except Exception:
        raise RuntimeError(f"factsCenter {path}: HTTP {r.status_code} non-JSON: {r.text[:200]!r}")
    if j.get("bizCode") != 10000:
        raise RuntimeError(f"factsCenter {path}: bizCode {j.get('bizCode')} message {j.get('message')!r}")
    return j


def factscenter_event(match_id, session=None, timeout=60):
    """GET /api/ng/factsCenter/event?eventId=sr:match:<id>&productId=1 -> data dict.

    No login required.  Contains the *SportyBet* markets with decimal odds.
    """
    s = session or _session()
    eid = match_id if str(match_id).startswith("sr:") else f"sr:match:{match_id}"
    j = _fc_get(s, "/factsCenter/event", {"eventId": eid, "productId": 1}, timeout=timeout)
    return j.get("data") or {}


def list_live_events(session=None, timeout=60):
    """GET /api/ng/factsCenter/commonThumbnailEvents -> flat list of live events."""
    s = session or _session()
    j = _fc_get(s, "/factsCenter/commonThumbnailEvents",
                {"sportId": "sr:sport:1", "productId": 1}, timeout=timeout)
    out = []

    def walk(x):
        if isinstance(x, dict):
            if isinstance(x.get("eventId"), str) and x["eventId"].startswith("sr:match:"):
                out.append(x)
                return
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(j.get("data"))
    return out


# ---------------------------------------------------------------- gismo token
def _evp_bytes_to_key(password: bytes, salt: bytes, key_len=32, iv_len=16):
    d = b""
    prev = b""
    while len(d) < key_len + iv_len:
        prev = hashlib.md5(prev + password + salt).digest()
        d += prev
    return d[:key_len], d[key_len:key_len + iv_len]


def _cryptojs_aes_decrypt(text_b64, passphrase):
    raw = base64.b64decode(text_b64)
    if raw[:8] != b"Salted__":
        raise ValueError("unexpected CryptoJS ciphertext header")
    salt, ct = raw[8:16], raw[16:]
    key, iv = _evp_bytes_to_key(passphrase.encode(), salt)
    return unpad(AES.new(key, AES.MODE_CBC, iv).decrypt(ct), 16).decode("utf-8")


_conns = threading.local()          # .pool: host -> keep-alive connection of this thread
_DROPPED = (http.client.BadStatusLine, http.client.IncompleteRead, ConnectionError,
            ssl.SSLEOFError, ssl.SSLZeroReturnError)


def _urlopen_get(url, headers, timeout):
    req = urllib.request.Request(url, headers=headers)
    r = urllib.request.urlopen(req, timeout=timeout)
    return r.status, r.read()


def _urllib_get(url, headers, timeout=40):
    """GET over a keep-alive connection (one per thread and host).

    urllib opens a new TLS connection per call (~0.9 s for gismo against ~0.25 s
    reused).  http.client is what urllib uses underneath, so the request is the
    same, and it sends the URL exactly as given: the raw ?T= token is untouched.
    A dropped connection is reopened once; a timeout is not retried.  HTTP errors
    raise urllib's HTTPError as before; proxies and redirects are left to urllib.
    """
    u = urllib.parse.urlsplit(url)
    if u.scheme != "https" or urllib.request.getproxies().get("https"):
        return _urlopen_get(url, headers, timeout)
    pool = _conns.__dict__.setdefault("pool", {})
    target = url.split(u.netloc, 1)[1] or "/"
    for last_try in (False, True):
        c = pool.get(u.netloc)
        if c is None:
            c = pool[u.netloc] = http.client.HTTPSConnection(u.netloc)
        c.timeout = timeout
        if c.sock is not None:
            c.sock.settimeout(timeout)
        try:
            c.request("GET", target, headers=headers)
            r = c.getresponse()
            body = r.read()
            break
        except BaseException as e:
            pool.pop(u.netloc, None)
            c.close()
            if last_try or not isinstance(e, _DROPPED):
                raise
    if r.status in (301, 302, 303, 307, 308):
        return _urlopen_get(url, headers, timeout)
    if r.status >= 400:
        raise urllib.error.HTTPError(url, r.status, r.reason, r.headers, io.BytesIO(body))
    return r.status, body


def get_gismo_token(force=False, timeout=40):
    """Get the ~24h Sportradar LMT fishnet token from the public licensing endpoint.

    The token is origin-bound: the licensing request must carry
    Referer https://www.sportybet.com/ .  Cached in .cache/gismo_token.json.
    """
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    if not force and TOKEN_CACHE.exists():
        try:
            c = json.loads(TOKEN_CACHE.read_text(encoding="utf-8"))
            if c.get("expirationTs", 0) > (time.time() + 300) * 1000:
                return c["token"]
        except Exception:
            pass
    url = f"https://widgets.sir.sportradar.com/{CLIENT_ID}/licensing"
    _st, body = _urllib_get(url, {"User-Agent": UA, "Accept": "application/json, text/plain, */*",
                                  "Referer": "https://www.sportybet.com/"}, timeout=timeout)
    lic = json.loads(body)
    dec = json.loads(_cryptojs_aes_decrypt(lic["text"], CLIENT_ID))
    ft = dec.get("fishnetToken") or {}
    token = ft.get("token", "")
    if not token:
        raise RuntimeError("licensing response had no fishnetToken")
    TOKEN_CACHE.write_text(json.dumps({"token": token, "expirationTs": ft.get("expirationTs"),
                                       "ttlSeconds": ft.get("ttlSeconds"),
                                       "fetched_utc": _utcnow()}), encoding="utf-8")
    return token


def gismo(feed, match_id, token=None, prefix="common", timeout=40):
    """GET https://lmt.fn.sportradar.com/<prefix>/en/Etc:UTC/gismo/<feed>/<id>?T=<token>.

    MUST use the stdlib and MUST append the raw token (never urlencode it).
    Returns doc[0]['data'] (dict or list).  Raises RuntimeError on gismo exceptions.
    """
    token = token or get_gismo_token()
    mid = str(match_id).split(":")[-1]
    url = f"https://lmt.fn.sportradar.com/{prefix}/en/Etc:UTC/gismo/{feed}/{mid}?T={token}"
    _st, b = _urllib_get(url, GISMO_H, timeout=timeout)
    j = json.loads(b)
    docs = j.get("doc") or []
    if not docs:
        raise RuntimeError(f"gismo {feed}: empty doc")
    d0 = docs[0]
    if d0.get("event") == "exception":
        msg = (d0.get("data") or {}).get("message", "")
        raise RuntimeError(f"gismo {feed}: exception {msg!r}")
    return d0.get("data")


def gismo_available(match_id, token=None):
    """Fetch the full set of gismo feeds we know are allowed for this match."""
    token = token or get_gismo_token()
    feeds = ["match_info", "match_timeline", "match_timelinedelta", "match_detailsextended",
             "match_statistics", "stats_match_situation", "stats_match_form", "match_markets"]
    out = {}
    for f in feeds:
        try:
            out[f] = gismo(f, match_id, token)
        except Exception as e:  # missing feed must not kill the snapshot
            out[f] = {"__error__": str(e)[:200]}
    return out


def gismo_versusrecent(team1_uid, team2_uid, token=None, timeout=40):
    """GET .../gismo/stats_team_versusrecent/<team1_uid>/<team2_uid>?T=...

    H2H previous meetings (the only variant that works: both team ids in the
    path; ?teamid2=... gives 'exception').  Use match_info teams.*.uid.
    Returns the parsed data dict (keys: matches, tournaments, teams, ...).
    """
    token = token or get_gismo_token()
    url = (f"https://lmt.fn.sportradar.com/common/en/Etc:UTC/gismo/"
           f"stats_team_versusrecent/{team1_uid}/{team2_uid}?T={token}")
    _st, b = _urllib_get(url, GISMO_H, timeout=timeout)
    j = json.loads(b)
    d0 = (j.get("doc") or [{}])[0]
    if d0.get("event") == "exception":
        raise RuntimeError("gismo stats_team_versusrecent: " + str((d0.get("data") or {}).get("message"))[:150])
    return d0.get("data") or {}


def form_pct(form_types):
    """DOM 'form %' = points from the FIRST FIVE form entries / 15 * 100.

    gismo form list is newest-first and carries only W/D/L types.  Verified:
    home [L,D,L,W,L,...] -> 4/15 -> 27 %, away [W,W,W,W,W,...] -> 15/15 -> 100 %
    (same as the scraper's [FORM] home=27% away=100% log line at HT).
    """
    pts = {"W": 3, "D": 1, "L": 0}
    last5 = (form_types or [])[:5]
    if len(last5) < 5:
        return None
    return round(sum(pts.get((x or {}).get("type"), 0) for x in last5) / 15.0 * 100)


def gismo_team_lastx(team_uid, token=None, timeout=40):
    """GET .../gismo/stats_team_lastx/<team_uid>?T=...  (page calls this for
    the H2H / recent-form block; team uid from match_info teams.*.uid).
    Returns data dict: {'team':..., 'matches': [last up to 30 matches]...}."""
    token = token or get_gismo_token()
    url = (f"https://lmt.fn.sportradar.com/common/en/Etc:UTC/gismo/"
           f"stats_team_lastx/{team_uid}?T={token}")
    _st, b = _urllib_get(url, GISMO_H, timeout=timeout)
    d0 = (json.loads(b).get("doc") or [{}])[0]
    if d0.get("event") == "exception":
        raise RuntimeError("gismo stats_team_lastx: " + str((d0.get("data") or {}).get("message"))[:150])
    return d0.get("data") or {}


def recent_form_text(lastx_data, team_uid, current_match_id=None,
                     form_pct_value=None, n=5):
    """Rebuild the DOM footer's home_recent_form / away_recent_form text.

    Format (read from a completed scraper footer, match 72942654 Buriram):
        "D UTH1:1Uthai Thani FCW LAM5:1Lamphun WarriorsW MAN0:1Manila DiggerD AYU1:1Ayutthaya UtdD POR1:1Port FC60%"
      = for each of the last 5 matches, newest first, current match skipped:
            "<W|D|L> <opp abbr><home_score>:<away_score><opp name>"
        concatenated with NO separator, then "<form pct>%".
    Result: W if our side won, D if drawn, L otherwise; score is raw home:away.
    Verified byte-for-byte against the Buriram/Bangkok Utd footer (both sides).
    """
    uid = str(team_uid)
    parts = []
    for m in (lastx_data or {}).get("matches") or []:
        if current_match_id is not None and str(m.get("_id")) == str(current_match_id):
            continue
        teams = m.get("teams") or {}
        h = teams.get("home") or {}
        a = teams.get("away") or {}
        ours_home = str(h.get("uid")) == uid or str(h.get("_id")) == uid
        ours = h if ours_home else a
        them = a if ours_home else h
        r = m.get("result") or {}
        try:
            hs = int(r.get("home"))
            as_ = int(r.get("away"))
        except (TypeError, ValueError):
            continue
        w = r.get("winner")
        if w is None:
            letter = "D" if hs == as_ else ("W" if (hs > as_) == ours_home else "L")
        elif w == "home":
            letter = "W" if ours_home else "L"
        elif w == "away":
            letter = "L" if ours_home else "W"
        else:
            letter = "D"
        parts.append(f"{letter} {them.get('abbr') or ''}{hs}:{as_}{them.get('name') or ''}")
        if len(parts) >= n:
            break
    if not parts:
        return ""
    text = "".join(parts)
    if form_pct_value is not None:
        try:
            text += f"{int(round(float(str(form_pct_value).replace('%', ''))))}%"
        except (TypeError, ValueError):
            text += str(form_pct_value)
    return text


def h2h_summary_text(h2h_matches, home_uid=None):
    """Text summary from stats_team_versusrecent matches, in the DOM footer's
    style:  "PREVIOUS MEETINGS 3 0 2 WINS DRAWS WINS"  (home wins, draws, away
    wins over the last 5 previous meetings; current match excluded upstream).

    NOTE: the DOM text additionally carries "AVERAGE GOALS x SCORED a b
    CONCEDED c d" numbers that we could not reproduce from the feed (the
    headline W/D/W counts match the feed's last-5 meetings)."""
    ms = [m for m in (h2h_matches or [])][:5]
    if not ms:
        return ""
    hw = sum(1 for m in ms if (m.get("winner") == "home"))
    aw = sum(1 for m in ms if (m.get("winner") == "away"))
    dr = len(ms) - hw - aw
    return f"PREVIOUS MEETINGS {hw} {dr} {aw} WINS DRAWS WINS"


def ball_csv_from_target(timeline_events):
    """Map the gismo ball target to the scraper's ball_* columns.

    The API target is the HEAD of the latest `ballcoordinates` list (newest
    sample; equals the matchsituation X/Y in observations), X/Y in 0-100.
    The DOM's SVG uses viewBox 0 0 520 292 -> ball_x = X*5.2, ball_y = Y*2.92,
    ball_x_pct = X, ball_y_pct = Y.  (The DOM value itself was an animated
    in-between position; user accepted the API target as the ball position.)
    """
    b = parse_ball_location(timeline_events)
    coords = b.get("coordinates") or []
    if not coords:
        return {}
    p = coords[0]
    try:
        x = float(p.get("X"))
        y = float(p.get("Y"))
    except (TypeError, ValueError):
        return {}
    return {"ball_x": round(x * 5.2, 2), "ball_y": round(y * 2.92, 2),
            "ball_x_pct": round(x, 2), "ball_y_pct": round(y, 2)}


# ---------------------------------------------------------------- odds mapping
def _k(s):
    return str(s).lower().replace(" ", "_")


def ordinal(n, default=1):
    """1 -> '1st', 2 -> '2nd', 3 -> '3rd', 4 -> '4th' ... (browser 'Xth goal')."""
    try:
        n = int(str(n).split("|")[0])
    except (TypeError, ValueError):
        n = default
    if 10 <= n % 100 <= 20:
        suffix = "th"
    else:
        suffix = {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suffix}"


# factsCenter market names -> the title the SportyBet page (DOM / odds socket)
# shows.  The socket already sends the DOM names; factsCenter uses these
# spellings instead, so without the aliases the same market appears twice
# (e.g. halftime/fulltime_* stale seed + half_time/full_time_* live socket).
# These are name aliases only - no market semantics are changed.
DOM_ALIAS_IDS = {
    "47": ("halftime/fulltime_", "half_time/full_time_"),
    "810002": ("excluded_goals_-_1st_half_", "excluded_number_of_goals_-_first_half_"),
    "66": ("1st_half_-_handicap_", "1st_half_-_asian_handicap_"),
}


def _browser_key_alias(key, sp=None):
    """Rename an API/feed odds column to the SportyBet page (browser DOM) name.

    factsCenter / socket market titles differ from the page's DOM titles for a
    number of families (e.g. '2nd Half - Total' vs '2nd Half - Over/Under',
    'HT Home Total Odd/Even' vs 'half-time_home_team_total_goals_odd_or_even_*').
    Without this rewrite the same market ends up in two differently named CSV
    columns: the browser keeps its title-based name while the API adds an
    API-only alias column.  These are pure renames - no market semantics
    changed.  ``sp`` is the parsed market specifier dict (needed for the
    'current score' variants).
    """
    if not key:
        return key
    sp = sp or {}
    score = sp.get("score", "0:0")

    m = re.match(r"^1st_h_-_which_team_wins_the_rest_(home|draw|away)$", key)
    if m:
        return ("1st_half_-_which_team_wins_the_rest_"
                f"(current_score_{score})_{m.group(1)}")

    # team clean sheets ('Home Clean Sheet' -> 'home_team_clean_sheet')
    m = re.match(r"^(1st|2nd)_half_-_(home|away)_clean_sheet_(yes|no)$", key)
    if m:
        return f"{m.group(1)}_half_-_{m.group(2)}_team_clean_sheet_{m.group(3)}"

    # 1X2 & Total  ->  1x2_&_over/under_<line>_<over/under>_<line>_<team>
    m = re.match(r"^(1st|2nd)_half_-_1x2_&_total_(home|draw|away)_&_(over|under)_([\d.]+)$", key)
    if m:
        return (f"{m.group(1)}_half_-_1x2_&_over/under_{m.group(4)}_{m.group(3)}_"
                f"{m.group(4)}_{m.group(2)}")

    # 2nd Half - Total  ->  2nd_half_-_over/under_*
    m = re.match(r"^(1st|2nd)_half_-_total_(over|under)_([\d.]+)$", key)
    if m:
        return f"{m.group(1)}_half_-_over/under_{m.group(2)}_{m.group(3)}"

    # 2nd Half - Handicap (two-way Asian line) -> 2nd_half_-_asian_handicap_*
    m = re.match(r"^2nd_half_-_handicap_((?:home|away|draw)_\([+-][^)]*\))$", key)
    if m:
        return f"2nd_half_-_asian_handicap_{m.group(1)}"

    # rest of the 1st half
    m = re.match(r"^rest_of_1st_half_over/under_(over|under)_([\d.]+)$", key)
    if m:
        return (f"rest_of_first_half_total_goals_(current_score_{score})_"
                f"{m.group(1)}_{m.group(2)}")
    m = re.match(r"^rest_of_1st_half_asian_handicap_((?:home|away)_[+-][\d.]+)$", key)
    if m:
        return (f"rest_of_first_half_asian_handicap_(current_score_{score})_"
                f"{m.group(1)}")

    # half-time team totals odd/even
    m = re.match(r"^ht_(home|away)_total_odd/even_(even|odd)$", key)
    if m:
        return f"half-time_{m.group(1)}_team_total_goals_odd_or_even_{m.group(2)}"

    # HT / 2nd-half double chance & over/under
    m = re.match(r"^ht_dc_and_over/under_(.+)$", key)
    if m:
        return "half-time_double_chance_&_total_goals_" + m.group(1)
    m = re.match(r"^2nd_half_dc_and_over/under_(.+)$", key)
    if m:
        return "2nd_half_double_chance_&_total_goals_" + m.group(1)

    # double chance & GG/NG  (API: <row>_&_<yes|no> -> browser: <yes|no>_<row>)
    # API abbreviates 'DC' for the 1st-half market, 2nd half may arrive with
    # 'dc', 'double_chance' or the browser's '__double_chance' spelling.
    m = re.match(r"^(1st|2nd)_half_-_dc_&_gg/ng_(.+)_&_(yes|no)$", key)
    if m:
        pref = ("1st_half_-_double_chance_&_gg/ng_" if m.group(1) == "1st"
                else "2nd_half_-__double_chance_&_gg/ng_")
        return f"{pref}{m.group(3)}_{m.group(2)}"
    m = re.match(r"^(1st|2nd)_half_-_*double_chance_&_gg/ng_(.+)_&_(yes|no)$", key)
    if m:
        pref = ("1st_half_-_double_chance_&_gg/ng_" if m.group(1) == "1st"
                else "2nd_half_-__double_chance_&_gg/ng_")
        return f"{pref}{m.group(3)}_{m.group(2)}"

    # over/under & GG/NG  (API: over_2.5_&_no -> browser: no_over_2.5)
    m = re.match(r"^over/under_&_gg/ng_(over|under)_([\d.]+)_&_(yes|no)$", key)
    if m:
        return f"over/under_&_gg/ng_{m.group(3)}_{m.group(1)}_{m.group(2)}"

    m = re.match(r"^will_there_be_a_p\._s\._(yes|no)$", key)
    if m:
        return f"will_there_be_a_penalty_shootout_{m.group(1)}"

    m = re.match(r"^winning_method_(home|away)_(regular_time|overtime|penalties)$", key)
    if m:
        return f"winning_method_(whole_round)_{m.group(1)}_{m.group(2)}"

    m = re.match(r"^xth_goal_scored_\((10|15)_min\)_(.+)$", key)
    if m:
        return (f"when_will_the_1st_goal_be_scored_({m.group(1)}_min_interval)_"
                f"{m.group(2)}")

    m = re.match(r"^no_draw_both_teams_to_score_y/n_(yes|no)$", key)
    if m:
        return f"no_draw_both_teams_to_score_yes/no_{m.group(1)}"

    m = re.match(r"^gg_in_both_halves_yes/no_(yes|no)$", key)
    if m:
        return f"both_teams_to_score_in_both_halves_yes/no_{m.group(1)}"

    m = re.match(r"^(home|away)_to_score_in_both_halves_(yes|no)$", key)
    if m:
        return f"{m.group(1)}_team_to_score_in_both_halves_{m.group(2)}"
    m = re.match(r"^(home|away)_to_win_both_halves_(yes|no)$", key)
    if m:
        return f"{m.group(1)}_team_to_win_both_halves_{m.group(2)}"
    m = re.match(r"^(home|away)_to_win_either_half_(yes|no)$", key)
    if m:
        return f"{m.group(1)}_team_to_win_either_half_{m.group(2)}"
    m = re.match(r"^(home|away)_team_win_to_nil_(yes|no)$", key)
    if m:
        return f"{m.group(1)}_team_to_win_to_nil_{m.group(2)}"

    m = re.match(r"^ht_(home|away)_to_win_to_nil_yes/no_(yes|no)$", key)
    if m:
        return f"1st_half_{m.group(1)}_team_to_win_to_nil_{m.group(2)}"
    m = re.match(r"^2nd_half_(home|away)_to_win_to_nil_y/n_(yes|no)$", key)
    if m:
        return f"2nd_half_{m.group(1)}_team_to_win_to_nil_{m.group(2)}"

    m = re.match(r"^2nd_half_(home|away)_total_odd/even_(even|odd)$", key)
    if m:
        return f"2nd_half_{m.group(1)}_team_total_goals_odd_or_even_{m.group(2)}"

    return key


def csv_key_for(market, outcome, home_team, away_team):
    """Map one factsCenter (market, outcome) to the scraper's CSV column name.

    Mirrors scrape_data.extract_all_market_odds():
        f"{market_title.lower().replace(' ','_')}_{outcome_label.lower().replace(' ','_')}"
    Page titles differ from the API market names for a few families, which is
    what the id-specific branches handle.  Returns None for composite markets
    the DOM scraper never produced columns for.
    """
    key = _csv_key_for_raw(market, outcome, home_team, away_team)
    if not key:
        return key
    sp = {}
    for part in (market.get("specifier") or "").split("|"):
        if "=" in part:
            a, b = part.split("=", 1)
            sp[a.strip()] = b.strip()
    return _browser_key_alias(key, sp)


def _csv_key_for_raw(market, outcome, home_team, away_team):
    name = market.get("name") or ""
    desc = outcome.get("desc") or ""
    sp = {}
    for part in (market.get("specifier") or "").split("|"):
        if "=" in part:
            a, b = part.split("=", 1)
            sp[a.strip()] = b.strip()
    mid = str(market.get("id"))
    direct = _k(name) + "_" + _k(desc)

    # Composite "A & B" 2-D grid markets: the page's DOM reader builds the key as
    # "<market title>_<row label>_<column label>" (the API outcome desc is
    # "Column & Row", e.g. "Home & Over 2.5" -> "..._over_2.5_home").
    if " & " in name and " & " in desc:
        col_label, row_label = desc.split(" & ", 1)
        pref = ""
        base = name
        if " - " in name:                    # e.g. "1st Half - 1X2 & GG/NG"
            p, rest = name.split(" - ", 1)
            if " & " in rest:
                pref = _k(p) + "_-_"
                base = rest
        # socket pushes name these markets WITH the line embedded
        # ("1X2 & Over/Under 2.5", "Double Chance & Over/Under 3.5") while
        # factsCenter keeps the line in the specifier ("1X2 & Over/Under",
        # total=2.5).  Match both spellings, and take the line from the
        # specifier or, failing that, from the name's trailing token.
        total = sp.get("total", "")
        if not total:
            tail = base.rsplit(" ", 1)[-1]
            try:
                float(tail)
                total = tail
            except (TypeError, ValueError):
                total = ""
        prefix = None
        if base == "1X2 & GG/NG":
            prefix = "1x2_&_gg/ng"
        elif base.startswith("1X2 & Over/Under"):
            prefix = f"1x2_&_over/under_{total}"
        elif base == "Double Chance & GG/NG":
            prefix = "double_chance_&_gg/ng"
        elif base.startswith("Double Chance & Over/Under") or base == "Double Chance & Total":
            prefix = f"double_chance_&_over/under_{total}"
        if prefix:
            return f"{pref}{prefix}_{_k(row_label)}_{_k(col_label)}"

    if mid == "8":
        # factsCenter "Next Goal" (specifier goalnr=N) = the page's "<N>th Goal"
        # market: 1st Goal at 0:0, 2nd Goal after one goal, and so on.
        return f"{ordinal(sp.get('goalnr'))}_goal_" + _k(desc)
    if mid in DOM_ALIAS_IDS:
        old, new = DOM_ALIAS_IDS[mid]
        return new + _k(desc)
    if name.strip().lower() == "1st half - next goal":
        # page shows "1st Half - 1st Goal" / "... 2nd Goal" (same dynamic goalnr)
        return f"1st_half_-_{ordinal(sp.get('goalnr'))}_goal_" + _k(desc)
    if mid == "14":
        return f"handicap_{sp.get('hcp', '')}_{_k(desc)}"
    if mid == "16":
        return f"asian_handicap_{sp.get('hcp', '')}_{_k(desc)}"
    if mid == "7":
        return f"rest_of_the_match_(current_score_{sp.get('score', '')})_{_k(desc)}"
    if mid == "19":
        return f"{_k(home_team)}_over/under_{_k(desc)}"
    if mid == "20":
        return f"{_k(away_team)}_over/under_{_k(desc)}"
    if mid == "450004":
        return "excluded_number_of_goals_" + _k(desc)
    if mid == "450005":
        return "excluded_number_of_goals_-_home_" + _k(desc)
    if mid == "450006":
        return "excluded_number_of_goals_-_away_" + _k(desc)
    if mid == "23":
        return "home_team_goals_" + _k(desc)
    if mid == "24":
        return "away_team_goals_" + _k(desc)
    if mid == "900028":
        return f"rest_of_match_total_goals_(current_score_{sp.get('score', '')})_{_k(desc)}"
    if mid == "900035":
        return f"rest_of_match_asian_handicap_(current_score_{sp.get('score', '')})_{_k(desc)}"
    if mid == "41":
        return f"correct_score_[{sp.get('score', '')}]_{_k(desc)}"
    if mid in ("37", "35", "547", "546"):
        return None  # composite markets; the DOM scraper has no columns for them
    return direct


def parse_event_markets(event_data):
    """factsCenter/event -> odds dicts keyed exactly like the scraper CSV.

    Returns (odds_prob, odds_raw, rows):
      odds_prob[csv_key] = round((1/odds) / sum(1/odds within market+specifier), 4)
      odds_raw [csv_key] = decimal odds (str->float)
      rows = list of dicts (all outcomes, incl. inactive / unmapped).
    """
    from collections import defaultdict

    home = event_data.get("homeTeamName") or ""
    away = event_data.get("awayTeamName") or ""
    rows = []
    for m in event_data.get("markets") or []:
        for o in m.get("outcomes") or []:
            try:
                odds = float(o.get("odds")) if o.get("odds") not in (None, "") else None
            except (TypeError, ValueError):
                odds = None
            rows.append({
                "csv_key": csv_key_for(m, o, home, away), "market_id": str(m.get("id")),
                "market_name": m.get("name"), "specifier": m.get("specifier"),
                "outcome_id": o.get("id"), "desc": o.get("desc"), "odds": odds,
                "probability": o.get("probability"), "isActive": o.get("isActive"),
            })
    groups = defaultdict(list)
    for r in rows:
        if r["odds"] and r["isActive"]:
            groups[(r["market_id"], r["specifier"])].append(r)
    prob = {}
    raw = {}
    for _g, rs in groups.items():
        tot = sum(1.0 / r["odds"] for r in rs)
        for r in rs:
            if not r["csv_key"]:
                continue
            prob[r["csv_key"]] = round((1.0 / r["odds"]) / tot, 4) if tot else None
            raw[r["csv_key"]] = r["odds"]
    return prob, raw, rows


# ---------------------------------------------------------------- gismo parsing
def parse_stats(detail_data):
    """gismo match_detailsextended -> {home_/away_<csv stat>: value}."""
    out = {}
    vals = (detail_data or {}).get("values") or {}
    for sid, suffix in STAT_IDS.items():
        v = vals.get(sid)
        if not isinstance(v, dict):
            continue
        h = (v.get("value") or {}).get("home")
        a = (v.get("value") or {}).get("away")
        if h is not None:
            out["home_" + suffix] = h
        if a is not None:
            out["away_" + suffix] = a
    da = vals.get(DANGEROUS_ATTACK_ID)
    if isinstance(da, dict):
        h = (da.get("value") or {}).get("home")
        a = (da.get("value") or {}).get("away")
        if h is not None:
            out["home_dangerous_attacks"] = h
        if a is not None:
            out["away_dangerous_attacks"] = a
    return out


def derive_situation_metrics(situation_data, stats=None):
    """Derive the two DOM-only attack metrics from gismo stats_match_situation.

    stats_match_situation.data is a per-minute list; for each side it has
      dangerous      = seconds spent in a dangerous attack during that minute
      dangerouscount = number of dangerous attacks in that minute
    The DOM "Time in dangerous attack" % and the attack-panel clock are simply
    the cumulative ratios of those:
      dangerous_attack_pct  = round(100 * Htime / (Htime + Atime))
      avg_min_per_attack    = round(time / count)  seconds, DOM shows "0::SS"
    Verified on CSV rows ts 2651 (67/33, 0::14 / 0::16) and ts 2728 (68/32,
    0::13 / 0::15) using the cumulative sums at 45+0 / 45+1.

    (The gismo `dangerousattackpercentage` value is a DIFFERENT metric - each
    team's own share of its time, 35/21 here - so it is not used.)
    """
    rows = (situation_data or {}).get("data") or []
    if not rows:
        return {}
    tot = {"home": {"dangerous": 0, "dangerouscount": 0}, "away": {"dangerous": 0, "dangerouscount": 0}}
    for r in rows:
        for side in ("home", "away"):
            s = r.get(side) or {}
            tot[side]["dangerous"] += s.get("dangerous") or 0
            tot[side]["dangerouscount"] += s.get("dangerouscount") or 0
    out = {}
    th, ta = tot["home"]["dangerous"], tot["away"]["dangerous"]
    if th + ta:
        out["home_dangerous_attack_pct"] = round(100.0 * th / (th + ta))
        out["away_dangerous_attack_pct"] = round(100.0 * ta / (th + ta))
    for side in ("home", "away"):
        c = tot[side]["dangerouscount"]
        if c:
            sec = round(tot[side]["dangerous"] / c)
            out[f"{side}_avg_min_per_attack"] = f"0:{sec}"   # single colon (current DOM scraper)
        else:
            # no dangerous attack yet: the DOM shows "0:00" for that side, so
            # emit the column with the same zero value instead of omitting it
            # (otherwise home_avg_min_per_attack is missing from the API CSV
            # until the first dangerous attack, while away_... is present).
            out[f"{side}_avg_min_per_attack"] = "0:00"
    return out


def derive_conversion_rates(score_home, score_away, stats):
    """DOM shows goals/attempts*100 ('' when 0 attempts)."""
    out = {}
    for side, goals in (("home", score_home), ("away", score_away)):
        att = stats.get(f"{side}_attempts")
        try:
            a = float(att)
            out[f"{side}_conversion_rate"] = str(int(round(100.0 * goals / a))) if a else "-"
        except (TypeError, ValueError, ZeroDivisionError):
            pass
    return out


def parse_situation(timeline_events):
    """Latest gismo 'matchsituation' event -> {situation_team, situation_zone}."""
    sit = [e for e in (timeline_events or []) if e.get("type") == "matchsituation"]
    if not sit:
        return {}
    e = sit[-1]
    out = {}
    if e.get("team") in ("home", "away"):
        out["situation_team"] = e["team"]
    zone = SITUATION_ZONE_MAP.get((e.get("situation") or "").lower())
    if zone:
        out["situation_zone"] = zone
    return out


def parse_lineups(lineup_data=None, squads_data=None):
    """Lineups / formation / managers from gismo match_lineup + match_squads.

    Available only for matches with lineup coverage.  Championship 72340202
    (Bolton v Burnley): 11 starters + 9 subs per side, managers, formation
    "4-2-3-1" (formation lives in match_squads.<side>.startinglineup.formation).
    National League North 72759612: match_lineup == [] and squads empty ->
    returns {}.
    """
    if not isinstance(lineup_data, dict) or not lineup_data.get("teams"):
        return {}
    out = {}
    for side in ("home", "away"):
        team = (lineup_data.get("teams") or {}).get(side) or {}
        starters = []
        for mp in (lineup_data.get("players") or {}).get(side) or []:
            p = mp.get("player") or {}
            starters.append({
                "name": p.get("name"), "id": p.get("_id"), "shirt": mp.get("shirtnumber"),
                "position": (mp.get("position") or {}).get("name"),
                "matchpos": (mp.get("position") or {}).get("matchpos"),
                "minutes": mp.get("minutesplayed"),
            })
        subs = []
        for mp in (lineup_data.get("substitutes") or {}).get(side) or []:
            p = mp.get("player") or {}
            subs.append({"name": p.get("name"), "id": p.get("_id"),
                         "shirt": mp.get("shirtnumber"),
                         "position": (mp.get("position") or {}).get("name")})
        mgr = (lineup_data.get("managers") or {}).get(side) or {}
        out[side] = {"team": team.get("name"), "manager": mgr.get("name"),
                     "starting": starters, "substitutes": subs}
    if isinstance(squads_data, dict):
        for side in ("home", "away"):
            sl = (squads_data.get(side) or {}).get("startinglineup") or {}
            if isinstance(sl, dict) and sl.get("formation"):
                out.setdefault(side, {})["formation"] = sl["formation"]
    if not any((out.get(s) or {}).get("starting") for s in ("home", "away")):
        return {}
    return out


def parse_ball_location(timeline_events):
    """gismo ball coordinates -> {'coordinates': [...], 'uts': ..., ...}.

    gismo match_timeline's latest `ballcoordinates` event carries a short list
    of {team,X,Y} points in the same 0-100 space as event X/Y.  It exists even
    when coverage.ballspotting == false (verified for 72340202 and 72759612).
    ALSO returns the latest matchsituation X/Y and last event X/Y.

    CAUTION: the DOM ball_x_pct / ball_y_pct (scraped from the SVG polyline) is
    an animated widget position that moves TOWARDS these points; it was NOT
    numerically equal to any gismo coordinate in a 30-sample sync (0/268 equal).
    Treat this as the target/direction, not as a drop-in ball_x value.
    """
    evs = timeline_events or []
    out = {}
    bcs = [e for e in evs if e.get("type") == "ballcoordinates"]
    if bcs:
        out["coordinates"] = bcs[-1].get("coordinates") or []
        out["uts"] = bcs[-1].get("uts")
    sits = [e for e in evs if e.get("type") == "matchsituation"]
    if sits and sits[-1].get("X") is not None:
        e = sits[-1]
        out["situation_xy"] = {"X": e.get("X"), "Y": e.get("Y"), "team": e.get("team"),
                               "situation": e.get("situation")}
    xys = [e for e in evs if isinstance(e.get("X"), (int, float)) and isinstance(e.get("Y"), (int, float))]
    if xys:
        e = xys[-1]
        out["last_xy_event"] = {"type": e.get("type"), "name": e.get("name"),
                                "minute": _minute_label(e), "team": e.get("team"),
                                "X": e.get("X"), "Y": e.get("Y")}
    return out


def latest_event(timeline_events):
    """Last real timeline event -> CSV-like latest_event_* fields.

    NOTE: the DOM's latest_event_* comes from a transient pitch overlay chip and
    is not always the last timeline event; this is the API-side candidate.
    """
    ev = None
    for e in timeline_events or []:
        if e.get("type") in TIMELINE_SKIP_TYPES:
            continue
        if _minute_label(e) is None:
            continue
        ev = e
    if not ev:
        return {}
    return {"latest_event_minute": ev.get("time"),
            "latest_event_type": ev.get("name") or ev.get("type"),
            "latest_event_team": ev.get("team") if ev.get("team") in ("home", "away") else None}


def _minute_label(e):
    t = e.get("time")
    if not isinstance(t, (int, float)) or t < 0:
        return None
    s = f"{int(t)}'"
    it = e.get("injurytime")
    if isinstance(it, (int, float)) and it:
        s += f"+{int(it)}"
    return s


def parse_timeline(timeline_events):
    """gismo match_timeline events -> rows analogous to the events CSV.

    Keeps only events the DOM timeline shows (name with a real minute and team),
    the same filter that reproduced 44/44 rows of
    football_live_events_long_format_0_*.csv for this match.
    """
    out = []
    for e in timeline_events or []:
        typ = e.get("type")
        if typ in TIMELINE_SKIP_TYPES:
            continue
        minute = _minute_label(e)
        if minute is None:
            continue
        team = e.get("team")
        out.append({
            "event_minute": minute, "event_type": e.get("name") or typ,
            "event_team": team if team in ("home", "away") else None,
            # extras the DOM does not expose (from gismo):
            "seconds": e.get("seconds"), "gismo_type": typ,
            "x": e.get("X"), "y": e.get("Y"), "situation": e.get("situation"),
            "card": e.get("card"), "player": (e.get("player") or {}).get("name")
            if isinstance(e.get("player"), dict) else None,
        })
    return out


def _parse_clock(event_data, match_info):
    """factsCenter event + gismo match_info -> CSV match_minute/second/period."""
    out = {}
    ps = event_data.get("playedSeconds")
    if isinstance(ps, str) and ":" in ps:
        try:
            mm, ss = ps.split(":", 1)
            out["match_minute"] = int(mm)
            out["match_second"] = int(float(ss))
        except ValueError:
            pass
    ms = (event_data.get("matchStatus") or "").upper()
    out["match_period"] = {"H1": "1st", "HT": "1st", "H2": "2nd", "FT": "2nd",
                           "AET": "2nd", "PEN": "2nd"}.get(ms, ms or None)
    out["match_status"] = ms
    out["match_finished"] = ms in ("FT", "AET", "PEN")
    try:
        out["match_score_home"] = int(str(event_data.get("setScore", "")).split(":")[0])
        out["match_score_away"] = int(str(event_data.get("setScore", "")).split(":")[1])
    except (ValueError, IndexError):
        pass
    return out


def win_prob_proxy(gismo_markets):
    """DOM win_prob_* = round(gismo match_markets 1x2 outcome probability * 100).

    Verified against the scraper log at HT: [WINPROB] home=21 draw=26 away=53
    == round(0.21270*100), round(0.25857*100), round(0.52872*100).
    (The CSV value 22/25/53 was the previous enrichment's cached value; the DOM
    was re-read to 21/26/53 during halftime and matches this formula.)
    Returns {} if unavailable."""
    markets = (gismo_markets or {}).get("markets") or []
    for m in markets:
        if str(m.get("_marketId")) == "1":
            outs = m.get("outcomes") or []
            if len(outs) == 3:
                p = [o.get("probability") for o in outs]
                if all(isinstance(x, (int, float)) for x in p):
                    # gismo order is competitor1 (home), draw, competitor2 (away)
                    return {"win_prob_home": int(round(p[0] * 100)),
                            "win_prob_draw": int(round(p[1] * 100)),
                            "win_prob_away": int(round(p[2] * 100))}
    return {}


# ---------------------------------------------------------------- snapshot
def fetch_live_snapshot(match_id, include_gismo=True, timeout=60):
    """Fetch an API-only snapshot for one live match.

    Returns a dict with grouped fields (see module docstring).  Nothing here
    touches Selenium/Chrome.  factsCenter/event is anonymous-access.
    """
    match_id = str(match_id).split(":")[-1]
    s = _session()
    ev = factscenter_event(match_id, session=s, timeout=timeout)
    snap = {
        "match_id": match_id, "event_id": ev.get("eventId"), "fetched_utc": _utcnow(),
        "teams": {"home": ev.get("homeTeamName"), "away": ev.get("awayTeamName")},
        "event_status": {"status": ev.get("status"), "matchStatus": ev.get("matchStatus"),
                         "period": ev.get("period"), "playedSeconds": ev.get("playedSeconds"),
                         "setScore": ev.get("setScore")},
        "missing": [], "notes": {},
    }
    prob, raw, rows = parse_event_markets(ev)
    snap["odds"] = prob
    snap["odds_raw"] = raw
    snap["odds_rows"] = rows
    snap["n_markets"] = len(ev.get("markets") or [])
    clock = _parse_clock(ev, None)
    snap.update(clock)

    if include_gismo:
        try:
            token = get_gismo_token()
            gi = gismo_available(match_id, token)
            snap["gismo_ok"] = sorted([k for k, v in gi.items() if not (isinstance(v, dict) and "__error__" in v)])
            snap["gismo_errors"] = {k: v.get("__error__") for k, v in gi.items()
                                    if isinstance(v, dict) and "__error__" in v}
            stats = parse_stats(gi.get("match_detailsextended") or gi.get("match_statistics"))
            snap["stats"] = stats
            tl = gi.get("match_timeline") or {}
            evs = tl.get("events") if isinstance(tl, dict) else []
            snap["timeline"] = parse_timeline(evs)
            snap["situation"] = parse_situation(evs)
            snap["lineups"] = parse_lineups(gi.get("match_lineup"), gi.get("match_squads"))
            snap["ball"] = parse_ball_location(evs)
            snap["ball_csv"] = ball_csv_from_target(evs)   # ball_x/y + pct from target
            snap["latest_event"] = latest_event(evs)
            # derived DOM-only metrics (verified formula, see derive_situation_metrics)
            derived = derive_situation_metrics(gi.get("stats_match_situation"), stats)
            derived.update(derive_conversion_rates(snap.get("match_score_home"),
                                                   snap.get("match_score_away"), stats))
            if derived:
                snap["derived"] = derived
                stats.update(derived)
            wpp = win_prob_proxy(gi.get("match_markets"))
            if wpp:
                snap["win_prob"] = wpp
            # form (static context) + derived form %
            form = gi.get("stats_match_form") or {}
            try:
                teams = form.get("teams") or {}
                snap["form"] = {side: [(f.get("type")) for f in (teams.get(side) or {}).get("form", [])]
                                for side in ("home", "away")}
                snap["form_raw"] = {side: (teams.get(side) or {}).get("form", [])
                                    for side in ("home", "away")}
                snap["form_streak"] = {side: (teams.get(side) or {}).get("streak")
                                       for side in ("home", "away")}
                fh = form_pct(snap["form_raw"].get("home"))
                fa = form_pct(snap["form_raw"].get("away"))
                if fh is not None and fa is not None:
                    snap["form_pct"] = {"home_form_pct": f"{fh}%", "away_form_pct": f"{fa}%"}
            except Exception:
                pass
            mi = gi.get("match_info") or {}
            if isinstance(mi, dict) and isinstance(mi.get("match"), dict):
                snap["gismo_match_info"] = {
                    "status": (mi["match"].get("status") or {}).get("name"),
                    "timeinfo": mi["match"].get("timeinfo"),
                    "result": mi["match"].get("result"),
                    "p": mi["match"].get("p"),
                    "coverage": mi["match"].get("coverage"),
                }
                # ---- H2H previous meetings via stats_team_versusrecent/<uid1>/<uid2>
                try:
                    tm = mi["match"].get("teams") or {}
                    u1 = (tm.get("home") or {}).get("uid")
                    u2 = (tm.get("away") or {}).get("uid")
                    if u1 and u2:
                        vh = gismo_versusrecent(u1, u2, token)
                        hl = []
                        for m in vh.get("matches") or []:
                            if str(m.get("_id")) == str(mid):
                                continue      # current match is not a "previous meeting"
                            hl.append({
                                "id": m.get("_id"),
                                "date": (m.get("time") or {}).get("date"),
                                "time": (m.get("time") or {}).get("time"),
                                "home": ((m.get("teams") or {}).get("home") or {}).get("name"),
                                "away": ((m.get("teams") or {}).get("away") or {}).get("name"),
                                "home_score": (m.get("result") or {}).get("home"),
                                "away_score": (m.get("result") or {}).get("away"),
                                "winner": (m.get("result") or {}).get("winner"),
                            })
                        snap["h2h_matches"] = hl
                        snap["h2h_previous_meetings"] = h2h_summary_text(hl, u1)
                        # ---- recent-form text per side: stats_team_lastx/<uid> ----
                        try:
                            fp = snap.get("form_pct") or {}
                            lh = gismo_team_lastx(u1, token)
                            la = gismo_team_lastx(u2, token)
                            snap["recent_form"] = {
                                "home_recent_form": recent_form_text(
                                    lh, u1, mid, fp.get("home_form_pct")),
                                "away_recent_form": recent_form_text(
                                    la, u2, mid, fp.get("away_form_pct")),
                            }
                        except Exception as e:
                            snap["recent_form_error"] = repr(e)[:200]
                except Exception as e:
                    snap["h2h_error"] = repr(e)[:200]
        except Exception as e:  # gismo is best-effort; odds still returned
            snap["gismo_error"] = repr(e)[:300]

    # Conditional missing list: coverage differs a lot by competition tier.
    # (Championship: possession + lineups exist. National League North: neither.
    #  Ball coordinates exist for both but are the widget-animation TARGET, not
    #  the DOM's instantaneous ball_x_pct/ball_y_pct.)
    missing = []
    if "home_ball_possession" not in (snap.get("stats") or {}):
        missing += ["home_ball_possession", "away_ball_possession"]
    if not (snap.get("lineups") or {}):
        missing += ["lineups", "formations"]
    if not (snap.get("ball") or {}).get("coordinates"):
        missing += ["ball_x", "ball_y", "ball_x_pct", "ball_y_pct"]
    if not (snap.get("latest_event") or {}):
        missing += ["latest_event_minute", "latest_event_team", "latest_event_type"]
    if not (snap.get("win_prob") or {}):
        missing += ["win_prob_home", "win_prob_draw", "win_prob_away"]
    if not (snap.get("form_pct") or {}):
        missing += ["home_form_pct", "away_form_pct"]
    if not (snap.get("h2h_matches") or []):
        missing += ["h2h_previous_meetings"]
    if not (snap.get("recent_form") or {}).get("home_recent_form"):
        missing += ["home_recent_form", "away_recent_form"]
    snap["missing"] = missing
    return snap


def flatten_snapshot(snap):
    """Flat {CSV-like column: value} for the fields the API can supply."""
    row = {}
    for k in ("match_minute", "match_second", "match_period", "match_score_home",
              "match_score_away", "match_finished"):
        if k in snap and snap[k] is not None:
            row[k] = snap[k]
    row.update(snap.get("stats") or {})
    row.update(snap.get("situation") or {})
    row.update(snap.get("odds") or {})
    row.update(snap.get("win_prob") or {})
    row.update(snap.get("form_pct") or {})
    row.update(snap.get("latest_event") or {})
    row.update(snap.get("ball_csv") or {})
    row.update(snap.get("recent_form") or {})
    return row


def main(argv=None):
    """CLI: ``python -m Database.Get_data.sportybet_api.api_data [match_id]``."""
    argv = sys.argv[1:] if argv is None else list(argv)
    mid = argv[0] if argv else "75186258"
    snap = fetch_live_snapshot(mid)
    print(json.dumps({k: v for k, v in snap.items() if k not in ("odds_rows", "timeline")},
                     ensure_ascii=False, indent=1)[:8000])
    flat = flatten_snapshot(snap)
    print("\nFLAT FIELDS:", len(flat), "| odds:", len(snap.get("odds") or {}),
          "| stats:", len(snap.get("stats") or {}), "| timeline:", len(snap.get("timeline") or []))


if __name__ == "__main__":
    main()
