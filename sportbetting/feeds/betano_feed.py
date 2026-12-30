"""Betano NG — Kaizen platform.

* League tree: ``/api/sport/football/`` → ``regionGroups[].regions[].leagues[]``.
* League events: ``/api/sport/football/<region>/<league>/<id>/`` → blocks[].events[]
  each carrying ``betRadarId`` (the **same** Sportradar id as SportyBet/MSport).
* Full markets: ``/api/match-odds/<slug>/<event_id>/`` → ``data.event.markets[]``.

Markets are either *simple* (``selections[]`` directly on the market, e.g. 1X2,
BTTS) or *table* (``tableLayout.rows[].groupSelections[].selections[]``, one row
per line, e.g. totals/handicaps).  Selection ``name`` is the outcome label and
``handicap``/row ``title`` is the line.
"""
from __future__ import annotations

import re
import time
from typing import Any

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.core.team_match import norm_team_name
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_BASE = "https://www.betano.ng"
_HEADERS = {"Referer": _BASE + "/", "Accept": "application/json"}

# Betano market type -> (canonical market_type, specifier key)
_BETANO_MARKETS: dict[str, tuple[str, str]] = {
    "MRES": ("1x2", ""),
    "DBLC": ("double_chance", ""),
    "DNOB": ("draw_no_bet", ""),
    "HCTG": ("total_goals", "total"),
    "BTSC": ("both_teams_score", ""),
    "FHOT": ("european_handicap", "hcp"),
    "OUH1": ("1st_half_total_goals", "total"),
    "OUHG": ("home_total_goals", "total"),
    "OUAG": ("away_total_goals", "total"),
    "HTFT": ("ht_ft", ""),
}

_CACHE: dict[str, Any] = {"leagues": None, "leagues_at": 0.0}


def _get(url: str, *, params: dict | None = None, timeout: int = 30) -> dict:
    r = creq.get(url, params=params, impersonate="chrome", timeout=timeout, headers=_HEADERS)
    if r.status_code != 200:
        raise RuntimeError(f"betano HTTP {r.status_code}")
    return r.json()


def _fmt_line(p: Any) -> str:
    if p is None:
        return ""
    try:
        f = float(p)
    except (TypeError, ValueError):
        return str(p)
    if f == int(f):
        return str(int(f))
    return "%g" % round(f, 3)


def _norm(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (name or "").lower())


def _outcome_key(mtype: str, label: str, home: str, away: str) -> str | None:
    s = (label or "").strip()
    sl = s.lower()
    if mtype == "1x2":
        return {"1": "home", "x": "draw", "2": "away"}.get(sl)
    if mtype == "both_teams_score":
        return {"yes": "yes", "no": "no"}.get(sl)
    if mtype == "double_chance":
        h, a, d = _norm(home), _norm(away), "draw"
        ls = _norm(s)
        if h in ls and d in ls:
            return "1x"
        if h in ls and a in ls:
            return "12"
        if a in ls and d in ls:
            return "x2"
        return None
    if mtype == "draw_no_bet":
        return "home" if _norm(s) == _norm(home) else ("away" if _norm(s) == _norm(away) else None)
    if mtype in ("total_goals", "home_total_goals", "away_total_goals", "1st_half_total_goals"):
        if sl.startswith("over"):
            return "over"
        if sl.startswith("under"):
            return "under"
        return None
    if mtype == "european_handicap":
        if sl in ("1", "home") or _norm(s) == _norm(home):
            return "home"
        if sl in ("x", "draw"):
            return "draw"
        if sl in ("2", "away") or _norm(s) == _norm(away):
            return "away"
        return None
    if mtype == "ht_ft":
        return _htft_key(s, home, away)
    return None


def _htft_key(label: str, home: str, away: str) -> str | None:
    parts = [p.strip().lower() for p in label.split("/")]
    if len(parts) != 2:
        return None

    def side(x: str) -> str:
        xn = _norm(x)
        if xn == _norm(home):
            return "1"
        if xn == _norm(away):
            return "2"
        if xn == "draw" or x in ("x",):
            return "x"
        return ""

    a, b = side(parts[0]), side(parts[1])
    if a and b:
        return f"{a}/{b}"
    return None


def _iter_selections(market: dict) -> list[tuple[str, Any]]:
    """Yield (line, selection) for a market, from simple or table layout."""
    out: list[tuple[str, Any]] = []
    tl = market.get("tableLayout")
    if isinstance(tl, dict):
        for row in tl.get("rows") or []:
            line = row.get("title")
            for gs in row.get("groupSelections") or []:
                for sel in gs.get("selections") or []:
                    out.append((line, sel))
        return out
    for sel in market.get("selections") or []:
        out.append((market.get("handicap"), sel))
    return out


class BetanoOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.BETANO]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=False,
            integration="full",
            notes="Kaizen: league tree + match-odds (betRadarId = sr id)",
        )

    def _league_map(self) -> dict[str, str]:
        now = time.time()
        if _CACHE["leagues"] and now - _CACHE["leagues_at"] < 600:
            return _CACHE["leagues"]
        j = _get(_BASE + "/api/sport/football/")
        data = j.get("data") or {}
        m: dict[str, str] = {}
        for rg in data.get("regionGroups") or []:
            for reg in rg.get("regions") or []:
                for lg in reg.get("leagues") or []:
                    if lg.get("name") and lg.get("url"):
                        m[norm_team_name(lg["name"])] = lg["url"]
        _CACHE["leagues"] = m
        _CACHE["leagues_at"] = now
        return m

    def _event_teams(self, ev: dict) -> tuple[str, str]:
        parts = ev.get("participants") or []
        names = [str(p.get("name") or "") for p in parts if isinstance(p, dict)]
        if len(names) >= 2:
            return names[0], names[1]
        sn = ev.get("shortName") or ev.get("name") or ""
        halves = [x.strip() for x in sn.split("-")]
        if len(halves) >= 2:
            return halves[0], halves[1]
        return "", ""

    def _find_event(self, event: EventRef) -> dict[str, Any] | None:
        try:
            j = _get(_BASE + "/api/home/top-events-v2/")
            evs = ((j.get("data") or {}).get("topEventsV2") or {}).get("events") or {}
            for ev in evs.values():
                if str(ev.get("betRadarId") or ev.get("id") or "") == event.sr_match_id:
                    return ev
                if _teams_match(event, ev):
                    return ev
        except Exception:
            pass
        url = self._league_map().get(norm_team_name(event.league or ""))
        if url:
            try:
                j = _get(_BASE + "/api" + url)
                for blk in (j.get("data") or {}).get("blocks") or []:
                    for ev in blk.get("events") or []:
                        if str(ev.get("betRadarId") or "") == event.sr_match_id:
                            return ev
                        if _teams_match(event, ev):
                            return ev
            except Exception:
                pass
        return None

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        ev = self._find_event(event)
        if not ev:
            raise RuntimeError(f"betano: event not found for {event.home} v {event.away}")
        url = ev.get("url") or ""
        if not url.startswith("/match-odds/"):
            raise RuntimeError(f"betano: unexpected event url {url!r}")
        j = _get(_BASE + "/api" + url)
        data = j.get("data") or {}
        ev_full = data.get("event") or ev
        markets = ev_full.get("markets") or []
        home, away = self._event_teams(ev_full)
        return self._boards_from_markets(markets, event, home, away, fetched_at=time.time())

    def _boards_from_markets(
        self, markets: list, event: EventRef, home: str, away: str, *, fetched_at: float,
    ) -> list[MarketBoard]:
        boards: list[MarketBoard] = []
        for m in markets or []:
            if not isinstance(m, dict):
                continue
            pair = _BETANO_MARKETS.get(str(m.get("type") or ""))
            if not pair:
                continue
            mtype, spec_key = pair
            by_line: dict[str, dict[str, OutcomeOdds]] = {}
            for line, sel in _iter_selections(m):
                okey = _outcome_key(mtype, str(sel.get("name") or ""), home, away)
                if not okey:
                    continue
                try:
                    odds = float(sel.get("price"))
                except (TypeError, ValueError):
                    continue
                if odds <= 1.0:
                    continue
                ln = _fmt_line(sel.get("handicap") if line is None else line)
                q = OutcomeOdds(
                    outcome_key=okey,
                    label=str(sel.get("fullName") or sel.get("name") or okey),
                    decimal_odds=odds,
                    bookmaker=BookmakerId.BETANO,
                    market_id=str(m.get("id") or ""),
                    outcome_id=str(sel.get("id") or ""),
                    fetched_at=fetched_at,
                )
                by_line.setdefault(ln, {}).setdefault(okey, q)
            for ln, outcomes in by_line.items():
                specifier: dict[str, str] = {}
                if spec_key and ln:
                    specifier[spec_key] = ln
                bkey = market_board_key(mtype, specifier)
                board = MarketBoard(
                    board_key=bkey, market_type=mtype, specifier=specifier, event=event,
                )
                for okey, q in outcomes.items():
                    board.outcomes.setdefault(okey, {})[BookmakerId.BETANO] = q
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards


def _teams_match(calendar: EventRef, ev: dict) -> bool:
    parts = ev.get("participants") or []
    names = [str(p.get("name") or "") for p in parts if isinstance(p, dict)]
    if len(names) < 2:
        sn = ev.get("shortName") or ev.get("name") or ""
        names = [x.strip() for x in sn.split("-")]
    if len(names) < 2:
        return False
    from sportbetting.core.team_match import same_fixture_teams

    return same_fixture_teams(calendar.home, calendar.away, names[0], names[1])
