"""BetPawa — sportsbook v4 API (Sportradar-backed).

* List:  GET /api/sportsbook/v4/events/lists/by-queries?q={...}
* Detail: GET /api/sportsbook/v4/events/{eventId}

Headers required: ``X-Pawa-Brand: betpawa-nigeria``, ``X-Pawa-Language: en``.
Each event carries ``widgets[].id`` = the **Sportradar** id (type SPORTRADAR),
``participants[]`` (team names), and ``markets[]`` where each market has a
``marketType`` (id/name) + ``row[]`` (lines) of ``prices[]`` (name + decimal
``odds``).
"""
from __future__ import annotations

import json
import time
from typing import Any

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.core.team_match import same_fixture_teams
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_BASE = "https://www.betpawa.ng/api/sportsbook"
_HEADERS = {
    "Referer": "https://www.betpawa.ng/",
    "Accept": "application/json",
    "X-Pawa-Brand": "betpawa-nigeria",
    "X-Pawa-Language": "en",
    "deviceType": "web",
}

# BetPawa marketType id -> (canonical market_type, specifier key)
_MARKET_TYPES: dict[str, tuple[str, str]] = {
    "3743": ("1x2", ""),
    "4693": ("double_chance", ""),
    "4703": ("draw_no_bet", ""),
    "3795": ("both_teams_score", ""),
    "5000": ("total_goals", "total"),
    "5006": ("home_total_goals", "total"),
    "5003": ("away_total_goals", "total"),
    "4833": ("odd_even", ""),
    "3774": ("asian_handicap", "hcp"),
    "4724": ("european_handicap", "hcp"),
}

_OUTCOME_ALIAS = {
    "1": "home", "x": "draw", "2": "away",
    "1x": "1x", "12": "12", "x2": "x2",
    "yes": "yes", "no": "no", "odd": "odd", "even": "even",
}

_CACHE: dict[str, Any] = {"list": None, "list_at": 0.0, "detail": {}}
_TTL = 120.0


def _fmt_line(p: Any) -> str:
    try:
        f = float(p)
        return str(int(f)) if f == int(f) else "%g" % round(f, 3)
    except (TypeError, ValueError):
        return str(p)


def _sr_id(ev: dict) -> str | None:
    for w in ev.get("widgets") or []:
        if isinstance(w, dict) and str(w.get("type") or "").upper() == "SPORTRADAR":
            return str(w.get("id"))
    return None


class BetPawaOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.BETPAWA]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=False,
            integration="full",
            notes="sportsbook v4 events by-queries (widgets.id = sr id)",
        )

    def offered_event_ids(self) -> set[str]:
        try:
            return set(self._events().keys())
        except Exception:
            return set()

    def _events(self) -> dict[str, dict]:
        now = time.time()
        if _CACHE["list"] is None or now - _CACHE["list_at"] > _TTL:
            q = {"queries": [
                {"query": {"eventType": "UPCOMING", "categories": ["2"]},
                 "sort": {"startTime": "ASC"}, "take": 100},
                {"query": {"eventType": "LIVE", "categories": ["2"], "boosted": False},
                 "sort": {"competitionPriority": "DESC"}, "take": 100},
            ]}
            r = creq.get(f"{_BASE}/v4/events/lists/by-queries", params={"q": json.dumps(q)},
                         headers=_HEADERS, impersonate="chrome", timeout=30)
            if r.status_code != 200:
                raise RuntimeError(f"betpawa HTTP {r.status_code}")
            _CACHE["list"] = r.json()
            _CACHE["list_at"] = now
        by_sr: dict[str, dict] = {}
        for resp in (_CACHE["list"].get("responses") or []):
            for ev in (resp.get("responses") or []):
                if isinstance(ev, dict):
                    sr = _sr_id(ev)
                    if sr:
                        by_sr[sr] = ev
        return by_sr

    def _detail(self, event_id: str) -> dict:
        if event_id not in _CACHE["detail"]:
            r = creq.get(f"{_BASE}/v4/events/{event_id}", headers=_HEADERS,
                         impersonate="chrome", timeout=25)
            _CACHE["detail"][event_id] = r.json() if r.status_code == 200 else {}
        return _CACHE["detail"][event_id]

    def _find_event(self, by_sr: dict, event: EventRef) -> dict | None:
        if event.sr_match_id in by_sr:
            return by_sr[event.sr_match_id]
        for ev in by_sr.values():
            names = [str(p.get("name") or "") for p in ev.get("participants") or []]
            if len(names) >= 2 and same_fixture_teams(event.home, event.away, names[0], names[1]):
                return ev
        return None

    def match_url(self, event: EventRef) -> str | None:
        try:
            ev = self._find_event(self._events(), event)
            if ev and ev.get("id"):
                return f"https://www.betpawa.ng/event/{ev.get('id')}?filter=all"
        except Exception:
            pass
        return None

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        by_sr = self._events()
        ev = self._find_event(by_sr, event)
        if not ev:
            raise RuntimeError(f"betpawa: event {event.sr_match_id} not found")
        detail = self._detail(str(ev.get("id")))
        markets = detail.get("markets") or ev.get("markets") or []
        return self._boards_from_markets(markets, event, fetched_at=time.time())

    def _boards_from_markets(self, markets: list, event: EventRef, *, fetched_at: float) -> list[MarketBoard]:
        boards: list[MarketBoard] = []
        for m in markets or []:
            if not isinstance(m, dict):
                continue
            mt = m.get("marketType") or {}
            pair = _MARKET_TYPES.get(str(mt.get("id") or ""))
            if not pair:
                continue
            mtype, spec_key = pair
            for row in m.get("row") or []:
                if not isinstance(row, dict):
                    continue
                specifier: dict[str, str] = {}
                line = _fmt_line(row.get("name") or row.get("handicap") or row.get("value"))
                if spec_key and line:
                    specifier[spec_key] = line
                board = MarketBoard(
                    board_key=market_board_key(mtype, specifier),
                    market_type=mtype, specifier=specifier, event=event,
                )
                for p in row.get("prices") or []:
                    if not isinstance(p, dict):
                        continue
                    name = str(p.get("name") or "").strip().lower()
                    okey = _OUTCOME_ALIAS.get(name)
                    if not okey:
                        if name.startswith("over"):
                            okey = "over"
                        elif name.startswith("under"):
                            okey = "under"
                        else:
                            continue
                    try:
                        odds = float(p.get("odds"))
                    except (TypeError, ValueError):
                        continue
                    if odds <= 1.0:
                        continue
                    q = OutcomeOdds(
                        outcome_key=okey, label=str(p.get("displayName") or p.get("name") or okey),
                        decimal_odds=odds, bookmaker=BookmakerId.BETPAWA,
                        market_id=str(mt.get("id")), outcome_id=str(p.get("id")),
                        fetched_at=fetched_at,
                    )
                    board.outcomes.setdefault(okey, {})[BookmakerId.BETPAWA] = q
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards
