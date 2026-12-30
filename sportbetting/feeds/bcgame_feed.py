"""BC.Game — Betby/Sportradar SPT sportsbook API (browser-free HTTP).

Endpoints (all reachable with curl_cffi ``impersonate="chrome"`` only):
- live detail:   ``{api}/api/v4/live/brand/{brand}/event/en/{eventId}``
- prematch:      ``{api}/api/v4/prematch/brand/{brand}/event/en/{eventId}``
- search:        ``{api}/api/v1/search/query?q={name}&lang=en``
- markets desc:  ``{api}/api/v3/descriptions/brand/{brand}/markets/en``
- top events:    ``{api}/api/v1/top/events/{brand}/country/{c}/currency/{cur}/lang/{l}``

Event id resolution: the search endpoint returns ``type=="match"`` entries with
``id``, ``strings`` (the matched team name only) and ``scheduled`` (unix s).
We search by each team name, keep football matches whose kickoff is close to our
calendar start time, then verify the two competitor names in the event detail
(``events[id].desc.competitors``).

Market map (from ``/api/v3/descriptions/.../markets/en``):
  1  1x2            outcomes 1=home 2=draw 3=away
  10 double_chance  9=1X 10=12 11=X2
  18 total_goals    12=over 13=under   spec "total=1.5"
  16 asian_handicap 1714=home 1715=away spec "hcp=-1.5"
  11 draw_no_bet    4=home 5=away
  29 both_teams_score 74=yes 76=no
  19 home_total_goals 12=over 13=under
  20 away_total_goals 12=over 13=under
"""
from __future__ import annotations

import re
import threading
import time
from typing import Any
from urllib.parse import quote

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_API = "https://api-k-c7818b61-623.sptpub.com"
_BRAND = "2103509236163162112"
_HEADERS = {"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"}
_SITE = "https://bc.game"

# marketId -> (canonical market type, outcomeId -> outcome key, specifier key or "")
_MARKET_MAP: dict[str, tuple[str, dict[str, str], str]] = {
    "1": ("1x2", {"1": "home", "2": "draw", "3": "away"}, ""),
    "10": ("double_chance", {"9": "1x", "10": "12", "11": "x2"}, ""),
    "18": ("total_goals", {"12": "over", "13": "under"}, "total"),
    "16": ("asian_handicap", {"1714": "home", "1715": "away"}, "hcp"),
    "11": ("draw_no_bet", {"4": "home", "5": "away"}, ""),
    "29": ("both_teams_score", {"74": "yes", "76": "no"}, ""),
    "19": ("home_total_goals", {"12": "over", "13": "under"}, "total"),
    "20": ("away_total_goals", {"12": "over", "13": "under"}, "total"),
}

_NORM_RE = re.compile(r"[^a-z0-9]+")
_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _norm(name: str) -> str:
    return _NORM_RE.sub("", (name or "").lower())


def _name_match(a: str, b: str) -> bool:
    a, b = _norm(a), _norm(b)
    if not a or not b:
        return False
    if a == b:
        return True
    return len(a) >= 4 and len(b) >= 4 and (a in b or b in a)


def _slugify(name: str) -> str:
    return _SLUG_RE.sub("-", (name or "").lower()).strip("-")


def _spec_value(raw: str) -> str | None:
    """'total=1.5' -> '1.5', 'hcp=-1.5' -> '-1.5'."""
    if not raw:
        return None
    if "=" in raw:
        v = raw.split("=", 1)[1].strip()
    else:
        v = raw.strip()
    return v or None


_SPT_LOCK = threading.Lock()
_SPT_LAST = [0.0]
_SPT_MIN_INTERVAL = 0.35
_SEARCH_CACHE: dict[str, tuple[float, list]] = {}
_SEARCH_LOCK = threading.Lock()


def _get_json(url: str, timeout: float = 25.0) -> dict:
    # SPT blocks after a burst of requests (503 "access blocked") -> space requests out.
    with _SPT_LOCK:
        wait = _SPT_MIN_INTERVAL - (time.time() - _SPT_LAST[0])
        if wait > 0:
            time.sleep(wait)
        _SPT_LAST[0] = time.time()
    r = creq.get(url, impersonate="chrome", timeout=timeout, headers=_HEADERS)
    if r.status_code != 200:
        raise RuntimeError(f"bcgame HTTP {r.status_code} for {url[:110]}")
    return r.json()


class BCGameOddsFeed(OddsFeed):
    def __init__(self) -> None:
        from sportbetting.core.bookmakers import BOOKMAKERS

        self.bookmaker = BOOKMAKERS[BookmakerId.BCGAME]
        self._id_cache: dict[tuple, str | None] = {}
        self._neg_at: dict[tuple, float] = {}
        self._lock = threading.Lock()
        self._meta: dict[str, dict] = {}   # eventId -> {"slug","sport","cat","tour","cat_name","tour_name"}

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=False,
            integration="full",
            notes="BC.Game Betby SPT API (live+prematch event detail; search to resolve ids)",
        )

    # ------------------------------------------------------------------ #
    # Event id resolution
    # ------------------------------------------------------------------ #
    @staticmethod
    def _search(q: str) -> list[dict]:
        now = time.time()
        with _SEARCH_LOCK:
            ent = _SEARCH_CACHE.get(q)
            if ent and now - ent[0] < 45:
                return ent[1]
        url = f"{_API}/api/v1/search/query?q={quote(q)}&lang=en"
        try:
            j = _get_json(url)
        except Exception:
            return []
        found = j.get("found") or []
        with _SEARCH_LOCK:
            _SEARCH_CACHE[q] = (now, found)
        return found

    def _candidates(self, event: EventRef) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for q in (event.home, event.away):
            if not q:
                continue
            for m in self._search(q):
                if m.get("type") != "match":
                    continue
                if str(m.get("parent_sport_id") or "") != "1":
                    continue
                eid = str(m.get("id") or "")
                if not eid or eid in seen:
                    continue
                names = [s for s in (m.get("strings") or []) if s]
                if not any(_name_match(s, event.home) or _name_match(s, event.away) for s in names):
                    continue
                sched = m.get("scheduled")
                if sched and event.start_ts_ms:
                    try:
                        if abs(int(sched) * 1000 - int(event.start_ts_ms)) > 6 * 3600 * 1000:
                            continue
                    except (TypeError, ValueError):
                        pass
                seen.add(eid)
                out.append(eid)
            if out:
                break
        return out

    def _verify(self, eid: str, event: EventRef) -> bool:
        try:
            data = self._get_event(eid, event.is_live)
        except Exception:
            return False
        e = (data.get("events") or {}).get(eid) or {}
        comps = [c.get("name", "") for c in ((e.get("desc") or {}).get("competitors") or [])]
        if len(comps) < 2:
            return False
        return (any(_name_match(c, event.home) for c in comps)
                and any(_name_match(c, event.away) for c in comps))

    def resolve_event_id(self, event: EventRef) -> str | None:
        key = (_norm(event.home), _norm(event.away), event.start_ts_ms)
        with self._lock:
            if key in self._id_cache:
                return self._id_cache[key]
            if key in self._neg_at and time.time() - self._neg_at[key] < 300:
                return None
            cands = self._candidates(event)[:6]
            eid = None
            if len(cands) == 1:
                # name+scheduled already matched -> trust it, avoid an extra detail call
                eid = cands[0]
            else:
                for cand in cands:
                    if self._verify(cand, event):
                        eid = cand
                        break
            self._id_cache[key] = eid
            if not eid:
                self._neg_at[key] = time.time()
            return eid

    # ------------------------------------------------------------------ #
    # Odds
    # ------------------------------------------------------------------ #
    def _get_event(self, eid: str, live: bool) -> dict:
        kind = "live" if live else "prematch"
        return _get_json(f"{_API}/api/v4/{kind}/brand/{_BRAND}/event/en/{eid}")

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        eid = self.resolve_event_id(event)
        if not eid:
            raise RuntimeError(f"bcgame: no event id for {event.home} v {event.away}")
        data = self._get_event(eid, event.is_live)
        return self._boards_from_payload(data, event, eid, fetched_at=time.time())

    def _remember_meta(self, data: dict, eid: str, e: dict) -> None:
        desc = e.get("desc") or {}
        sports = data.get("sports") or {}
        tournaments = data.get("tournaments") or {}
        cats = data.get("categories") or {}
        sport = sports.get(str(desc.get("sport"))) or {}
        tour = tournaments.get(str(desc.get("tournament"))) or {}
        cat = cats.get(str(desc.get("category"))) or {}
        self._meta[eid] = {
            "sport_slug": sport.get("slug") or _slugify(sport.get("name") or ""),
            "cat_slug": cat.get("slug") or _slugify(cat.get("name") or ""),
            "tour_slug": tour.get("slug") or _slugify(tour.get("name") or ""),
            "event_slug": desc.get("slug") or "",
        }

    def _boards_from_payload(
        self, data: dict, event: EventRef, eid: str, *, fetched_at: float,
    ) -> list[MarketBoard]:
        evs = data.get("events") or {}
        e = evs.get(eid) or (next(iter(evs.values())) if evs else {})
        try:
            self._remember_meta(data, eid, e)
        except Exception:
            pass
        markets = e.get("markets") or {}
        boards: list[MarketBoard] = []
        for mid, by_spec in markets.items():
            mapping = _MARKET_MAP.get(str(mid))
            if not mapping:
                continue
            mtype, out_map, spec_key = mapping
            for raw_spec, outcomes in (by_spec or {}).items():
                spec: dict[str, str] = {}
                if spec_key:
                    val = _spec_value(str(raw_spec))
                    if val is None:
                        continue
                    spec[spec_key] = val
                board = MarketBoard(
                    board_key=market_board_key(mtype, spec),
                    market_type=mtype, specifier=spec, event=event,
                )
                for oid, od in (outcomes or {}).items():
                    if not isinstance(od, dict):
                        continue
                    okey = out_map.get(str(oid))
                    if not okey:
                        continue
                    try:
                        odds = float(od.get("k"))
                    except (TypeError, ValueError):
                        continue
                    if odds <= 1.0:
                        continue
                    board.outcomes.setdefault(okey, {})[self.bookmaker.id] = OutcomeOdds(
                        outcome_key=okey, label=okey, decimal_odds=odds,
                        bookmaker=self.bookmaker.id, market_id=str(mid),
                        outcome_id=str(oid), fetched_at=fetched_at,
                    )
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards

    def match_url(self, event: EventRef) -> str | None:
        eid = self.resolve_event_id(event)
        if not eid:
            return None
        meta = self._meta.get(eid) or {}
        if meta.get("sport_slug") and meta.get("event_slug"):
            parts = [_SITE, "sports", meta["sport_slug"]]
            if meta.get("cat_slug"):
                parts.append(meta["cat_slug"])
            if meta.get("tour_slug"):
                parts.append(meta["tour_slug"])
            parts.append(f"{meta['event_slug']}-{eid}")
            return "/".join(parts)
        return f"{_SITE}/sports"
