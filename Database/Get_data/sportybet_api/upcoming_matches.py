"""
Upcoming football match list for SportyBet — API only, NO browser / login needed.

What the upcoming page does
---------------------------
The page https://www.sportybet.com/ng/sport/football/upcoming?time=1 calls

    https://www.sportybet.com/api/ng/factsCenter/pcUpcomingEvents
        ?sportId=sr%3Asport%3A1
        &marketId=1%2C18%2C10%2C29%2C11%2C26%2C36%2C14%2C60100
        &pageSize=100&pageNum=1
        [&timeline=N]

`timeline=N` is the "Filter by start time" control, in hours from *now*
(1 / 3 / 6 / 24; the page's "All" filter omits it).  NOTE: the *page URL* uses
`?time=N`; the API ignores `time=` and expects `timeline=`.  `timeline=0` is
HTTP 422, so "All" is expressed by omitting the parameter.  The window is
measured from request time and slides: at 16:30:26 the 1 h list had the 13
matches kicking off at 17:00; at 16:31:29 it had 24 rows (17:00 and 17:30).

Response shape
--------------
{"bizCode": 10000, "message": "0#0",
 "data": {"totalNum": 13,
          "tournaments": [{"id": "sr:tournament:174",
                           "name": "National League South",   # league
                           "categoryName": "England Amateur", # country
                           "categoryId": "sr:category:252",
                           "events": [{"eventId": "sr:match:72758468",
                                       "gameId": "38760",
                                       "homeTeamName": "Hemel Hempstead Town",
                                       "awayTeamName": "Chesham United",
                                       "estimateStartTime": 1798293600000,
                                       "matchStatus": "Not start",
                                       "status": 0, "markets": [...], ...}]}]}}

`estimateStartTime` is a UTC epoch in milliseconds.  The page prints it in the
machine's local timezone as `.clock-time` (GMT+03:00 during the probe).
`totalNum` is the total number of events for the filter; one request returns
at most `pageSize` (100) events spread over tournaments, grouped by tournament
and NOT chronological.  Page 1 is in the same order as the page DOM.  Asking
for a pageNum past the end gives data {} with totalNum=None.

Verified 2026-12-26 against a logged-in Chrome session
-------------------------------------------------------
* 16:30:26  DOM 13 rows vs API timeline=1 (13): 13/13 same order, event id
  (DOM data-op "desktop-event_sr:match:72758468_market_1"), both team names,
  kick-off clock/time and league name ("categoryName" + " " + "name").
* 16:31:29  direct ?time=1 load: DOM 24 rows vs the page's own network
  response body (Chrome CDP): 24/24 same on all of the above.  A separate
  16:27 comparison also matched 100/100 for timeline=3, 6, 24 and All.
* DOM odds are 1X2 + ONE default Over/Under line per match (it was 1.5, 2.5,
  3, 3.5 or 4.5 depending on the match, not always 2.5).  Those odds equal the
  API's market "1" outcomes + the matching market "18" specifier for 24/24
  rows; the API also returns every other O/U line explicitly.  Which O/U line
  the page shows by default is the market "18" line with favourite=1 (its
  specifier is returned as ou_favourite_specifier, e.g. "total=3.5").
* DOM "ID: 38760" is the API `gameId`, NOT the match id.  The match id is the
  numeric tail of `eventId` (sr:match:72758468 -> 72758468), as used in URLs.
* Clicking a row lands on (no /live/ segment):
    https://www.sportybet.com/ng/sport/football/England_Amateur/National_League_South/
        Hemel_Hempstead_Town_vs_Chesham_United/sr:match:72758468
  A live_matches.build_match_url URL (.../sport/football/live/...) opens the Live
  Betting Single View "Oops! Failed to load game data" before kick-off.
  Therefore this module returns `url` = pre-match detail URL (click-verified)
  and `live_url` = live_matches.build_match_url(...) for once the match is live.
* timeline=24 included Simulated Reality League events: categoryName
  "Simulated Reality League", tournament "Premier League SRL", team names like
  "Coventry City Srl".  They are skipped by default (include_srl=True keeps
  them) using live_matches.is_srl.

Typical use
-----------
    from Database.Get_data.sportybet_api.upcoming_matches import (
        get_upcoming_football_matches, pick_earliest_upcoming)

    matches = get_upcoming_football_matches(1)          # next hour
    pick = pick_earliest_upcoming(exclude_ids=claimed) # dict with "url", or None
    driver.get(pick["url"])                             # pre-match page
"""
from __future__ import annotations

import datetime as _dt
import time
import urllib.parse

try:
    from Database.Get_data.sportybet_api.live_matches import build_match_url as _build_live_match_url
    from Database.Get_data.sportybet_api.live_matches import is_srl
except ImportError:  # direct script execution: python Database/Get_data/sportybet_api/upcoming_matches.py
    from live_matches import build_match_url as _build_live_match_url
    from live_matches import is_srl


API = "https://www.sportybet.com/api/ng/factsCenter/pcUpcomingEvents"
MARKET_IDS = "1,18,10,29,11,26,36,14,60100"   # same markets the upcoming page asks for
PAGE_SIZE = 100                                # API maximum observed to work
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")


# --------------------------------------------------------------------------- #
# URL / time helpers
# --------------------------------------------------------------------------- #
def build_upcoming_match_url(m: dict) -> str:
    """Pre-match SportyBet detail URL for an upcoming match dict.

    Same layout as live_matches.build_match_url but WITHOUT the ``live/`` path
    segment (that segment makes SportyBet show "Failed to load game data"
    before kick-off).  This is the URL observed when clicking an upcoming row:

    https://www.sportybet.com/ng/sport/football/<Category>/<Tournament>/
        <Home>_vs_<Away>/sr:match:<match_id>
    """
    live = _build_live_match_url(m)
    return live.replace("/sport/football/live/", "/sport/football/", 1).rstrip("/")


def _timeline_param(time_filter_hours):
    """'1 h'/1/3/6/24 -> number; 0/None/''/'all' -> None (All, no param)."""
    if time_filter_hours is None:
        return None
    if isinstance(time_filter_hours, str):
        s = time_filter_hours.strip().lower().replace(" ", "")
        if s in ("", "all", "any", "none"):
            return None
        s = s.rstrip("h")
        try:
            num = float(s)
        except ValueError:
            raise ValueError(f"invalid time_filter_hours: {time_filter_hours!r}") from None
    elif isinstance(time_filter_hours, bool) or not isinstance(time_filter_hours, (int, float)):
        raise ValueError(f"invalid time_filter_hours: {time_filter_hours!r}")
    else:
        num = float(time_filter_hours)
    if num == 0:
        return None
    if num < 0:
        raise ValueError("time_filter_hours must be >= 0 (0 / None = All)")
    return int(num) if num.is_integer() else num


def _local_dt(epoch_ms):
    """Epoch milliseconds -> timezone-aware local datetime (None if bad)."""
    try:
        return _dt.datetime.fromtimestamp(float(epoch_ms) / 1000.0,
                                          tz=_dt.timezone.utc).astimezone()
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _outcome_odds(markets, market_id, specifier=None):
    """Odds of one market as a list of floats (in API outcome order)."""
    for m in markets or []:
        if str(m.get("id")) != str(market_id):
            continue
        if specifier is not None and m.get("specifier") != specifier:
            continue
        return [_to_float(o.get("odds")) for o in (m.get("outcomes") or [])]
    return []


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #
def _event_to_match(tournament: dict, event: dict, include_markets: bool = False) -> dict:
    """Convert one API event (inside a tournament) to our flat match dict."""
    league = tournament.get("name") or ""
    category = tournament.get("categoryName") or ""
    eid = str(event.get("eventId") or "")
    mid = eid.split(":")[-1]
    home = event.get("homeTeamName") or ""
    away = event.get("awayTeamName") or ""
    est = event.get("estimateStartTime")
    dt = _local_dt(est)
    markets = event.get("markets") or []

    odds_1x2 = _outcome_odds(markets, "1")
    odds_ou25 = _outcome_odds(markets, "18", "total=2.5")
    fav_ou = next((x for x in markets
                   if str(x.get("id")) == "18" and x.get("favourite") not in (0, "0", None, False)),
                  None)
    fav_spec = fav_ou.get("specifier") if fav_ou else None
    fav_line = None
    if fav_spec and str(fav_spec).startswith("total="):
        fav_line = _to_float(str(fav_spec).split("=", 1)[1])
    fav_odds = _outcome_odds([fav_ou], "18") if fav_ou else []

    m = {
        # --- identity / teams / time ---
        "eventId": eid,                       # e.g. "sr:match:72758468"
        "match_id": mid,                      # e.g. "72758468" (tail of eventId)
        "gameId": str(event.get("gameId") or ""),  # DOM "ID: ..." is this, not match_id
        "home": home,
        "away": away,
        "start_time": dt.strftime("%Y-%m-%d %H:%M") if dt else None,  # LOCAL, like page clock-time
        "start_ts": int(est // 1000) if isinstance(est, (int, float)) else None,  # epoch seconds
        "estimateStartTime": est,             # raw epoch milliseconds (UTC)
        "start_iso": dt.isoformat(timespec="seconds") if dt else None,
        # --- league / category ---
        "league": league,                     # tournament name, e.g. "National League South"
        "tournament": league,                 # same key build_match_url() reads
        "category": category,                 # country, e.g. "England Amateur"
        "league_full": f"{category} {league}".strip(),  # the page's league header text
        # --- selection helpers ---
        "match_status": event.get("matchStatus"),
        "is_srl": is_srl({"home": home, "away": away, "tournament": league, "category": category}),
        "total_market_size": event.get("totalMarketSize"),
        "match_identifier": f"{home} vs {away} | {dt.strftime('%Y-%m-%d %H:%M') if dt else ''}",
        # --- odds (floats, None if market/outcome absent) ---
        "home_odd": odds_1x2[0] if len(odds_1x2) > 0 else None,
        "draw_odd": odds_1x2[1] if len(odds_1x2) > 1 else None,
        "away_odd": odds_1x2[2] if len(odds_1x2) > 2 else None,
        "over_2_5_odd": odds_ou25[0] if len(odds_ou25) > 0 else None,
        "under_2_5_odd": odds_ou25[1] if len(odds_ou25) > 1 else None,
        # The O/U line the DOM shows as its 2nd market: API market 18 with favourite=1.
        # Replicates old FindMatch: it only used this line when its specifier was "2.5".
        "ou_favourite_specifier": fav_spec,
        "ou_favourite_line": fav_line,
        "ou_favourite_over": fav_odds[0] if len(fav_odds) > 0 else None,
        "ou_favourite_under": fav_odds[1] if len(fav_odds) > 1 else None,
    }
    # Aliases with the key names the old DOM FindMatch flow returned.
    m["home_player"] = home
    m["away_player"] = away
    m["start_time_iso"] = m["start_iso"]
    m["url"] = build_upcoming_match_url(m)
    m["live_url"] = _build_live_match_url(m)   # only use once the match is live
    if include_markets:
        m["markets"] = markets                 # raw API markets (all O/U lines etc.)
    return m


# --------------------------------------------------------------------------- #
# API fetch
# --------------------------------------------------------------------------- #
def _fetch_page(timeline, page_num: int, timeout: int = 30, raise_errors: bool = False):
    params = [
        ("sportId", "sr:sport:1"),
        ("marketId", MARKET_IDS),
        ("pageSize", str(PAGE_SIZE)),
        ("pageNum", str(page_num)),
    ]
    if timeline is not None:
        params.append(("timeline", str(timeline)))
    url = API + "?" + urllib.parse.urlencode(params)
    try:
        from curl_cffi import requests as creq
        r = creq.get(url, headers={"User-Agent": UA, "Accept": "application/json"},
                     impersonate="chrome", timeout=timeout)
        if raise_errors and r.status_code != 200:
            raise RuntimeError(f"upcoming list page {page_num}: HTTP {r.status_code}")
        if r.status_code != 200:
            print(f"[UPCOMING-LIST] api status {r.status_code} on page {page_num}")
            return None
        return r.json()
    except Exception as e:  # network / JSON error: behave like live_matches (empty list)
        if raise_errors:
            raise
        print(f"[UPCOMING-LIST] api error: {e}")
        return None


def get_upcoming_football_matches(time_filter_hours=1, *, include_srl: bool = False,
                                  timeout: int = 30, max_pages: int = 50,
                                  include_markets: bool = False,
                                  raise_errors: bool = False) -> list:
    """Upcoming football matches from SportyBet's pcUpcomingEvents API (no browser).

    time_filter_hours
        The page's "Filter by start time": 1, 3, 6 or 24 (hours from now).
        ``None`` or ``0`` = "All" (the timeline parameter is omitted).  Other
        positive numbers are accepted by the API as well (2, 12, 48 ...).
        Because the window is relative to now, the 1 h list changes as the
        clock passes kick-off times.  A string like "1 h" / "all" also works.
    include_srl
        False (default) drops SRL / simulated events (see live_matches.is_srl).
        Pass True to keep them.  They only showed up in wider windows
        (timeline=24 / All); the 1 h snapshot had none.
    include_markets
        True adds ``markets`` (raw API list, every market/line/odds) to each dict.
    raise_errors
        True raises on any failed page instead of returning what was read so far
        (the pipeline's match check needs to tell "no matches" from "refused").
    max_pages
        Safety cap on the pageNum loop (100 events per page).

    Returns a list of dicts in API/page order: grouped by tournament, NOT
    chronological.  Fields include match_id, eventId, gameId, home, away,
    start_time ("YYYY-MM-DD HH:MM" local time, same as the page clock),
    start_ts (epoch seconds), estimateStartTime (epoch ms), start_iso,
    league, tournament, category, league_full, url (pre-match page),
    live_url (build_match_url, for once live), odds (1X2 + O/U 2.5, plus the
    DOM-displayed default O/U line: ou_favourite_specifier / ou_favourite_line /
    ou_favourite_over / ou_favourite_under),
    match_status, is_srl and old-flow aliases home_player / away_player.
    On network/API failure returns [] (prints "[UPCOMING-LIST] ...").
    """
    timeline = _timeline_param(time_filter_hours)
    out = []
    seen = set()
    page = 1
    while page <= max_pages:
        j = _fetch_page(timeline, page, timeout=timeout, raise_errors=raise_errors)
        if not j:
            break
        if raise_errors and j.get("bizCode") not in (10000, None):
            raise RuntimeError(f"upcoming list: bizCode {j.get('bizCode')} message {j.get('message')!r}")
        if j.get("bizCode") not in (10000, None):
            print(f"[UPCOMING-LIST] api bizCode={j.get('bizCode')} message={j.get('message')!r}")
            break
        data = j.get("data") or {}
        tournaments = data.get("tournaments") or []
        page_events = 0
        for t in tournaments:
            for e in (t.get("events") or []):
                page_events += 1
                eid = e.get("eventId")
                if eid in seen:
                    continue
                seen.add(eid)
                m = _event_to_match(t, e, include_markets=include_markets)
                if not include_srl and m.get("is_srl"):
                    continue
                out.append(m)
        if page_events == 0:
            break
        try:
            total = int(data.get("totalNum"))
        except (TypeError, ValueError):
            total = None
        # Stop once everything the API reported has been read, or a short page arrives.
        if total is not None and page * PAGE_SIZE >= total:
            break
        if page_events < PAGE_SIZE:
            break
        page += 1
    return out


def pick_earliest_upcoming(exclude_ids=(), *, time_filter_hours=1,
                           include_srl: bool = False, timeout: int = 30,
                           predicate=None):
    """Soonest-kicking-off, non-excluded upcoming football match (dict with "url"), or None.

    Parameters
    ----------
    exclude_ids
        Iterable of ids already used/claimed.  Matched against ``match_id``
        (also accepts "sr:match:<id>" / the numeric tail) and against
        ``gameId`` (the "ID: 38760" number the page shows).
    time_filter_hours
        Horizon passed to get_upcoming_football_matches (default 1 = the
        page's "1 h" filter).  Pass None/0 for the All list.
    include_srl
        False (default) skips SRL/simulated matches.
    predicate
        Optional callable(match_dict) -> bool for extra filtering, e.g.
        ``lambda m: m["over_2_5_odd"] is not None and 2.0 <= m["over_2_5_odd"] <= 2.4``.

    Matches whose estimateStartTime is already in the past are ignored.
    Among the rest the smallest epoch start time wins; equal kick-off times
    keep API/page order (stable sort, same behaviour as the old DOM flow).
    The returned dict is a copy with "url" (pre-match page, click-verified)
    and "live_url" (live_matches.build_match_url; for use once live).
    """
    ex = {str(x).strip().split(":")[-1] for x in (exclude_ids or ())}
    matches = get_upcoming_football_matches(time_filter_hours=time_filter_hours,
                                            include_srl=include_srl, timeout=timeout)
    now_ms = time.time() * 1000.0
    candidates = []
    for m in matches:
        if str(m.get("match_id")) in ex or str(m.get("gameId")) in ex:
            continue
        est = m.get("estimateStartTime")
        if not isinstance(est, (int, float)) or est <= now_ms:
            continue  # unknown or already started (the list can lag a few seconds)
        if predicate is not None and not predicate(m):
            continue
        candidates.append(m)
    if not candidates:
        return None
    # Stable sort: equal kick-off times keep API/page order (like the old DOM flow did).
    candidates.sort(key=lambda m: m["estimateStartTime"])
    pick = dict(candidates[0])
    if not pick.get("url"):
        pick["url"] = build_upcoming_match_url(pick)
    if not pick.get("live_url"):
        pick["live_url"] = _build_live_match_url(pick)
    return pick


def main():
    """CLI: list the next hour of upcoming football matches."""
    ms = get_upcoming_football_matches(1)
    print(f"{len(ms)} upcoming football matches in the next hour")
    for m in sorted(ms, key=lambda x: x.get("estimateStartTime") or 0)[:15]:
        print(f'{m["start_time"]}  {m["category"]} / {m["league"]}  |  '
              f'{m["home"]} vs {m["away"]}  |  id {m["match_id"]}  |  '
              f'1X2 {m["home_odd"]}/{m["draw_odd"]}/{m["away_odd"]}  O2.5 {m["over_2_5_odd"]}')
        print("   ", m["url"])
    pick = pick_earliest_upcoming()
    print("earliest:", None if not pick else (pick["home"], pick["away"], pick["start_time"], pick["url"]))


if __name__ == "__main__":
    main()
