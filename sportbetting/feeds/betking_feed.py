"""BetKing — feeds/prematch/GetEvents (full prematch list, odds inline).

GET /api/feeds/prematch/GetEvents/{lang}/{date}/0/0/1  (1 = Football)

Response: ``AreaMatches[0].Items[]`` — each event carries ``ExtProvIDItem``
(the **Sportradar** id, same as SportyBet), ``ItemName`` ("Home - Away"),
``Teams[]``, and ``OddsCollection[]``.  Each OddsCollection has ``OddsType``
(market type id/name), ``SpecialBetValue`` (the line) and ``MatchOdds[]`` with
``OddAttribute.OddName`` (outcome) + ``Outcome.OddOutcome`` (decimal odds).
"""
from __future__ import annotations

import datetime as dt
import time
from typing import Any

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.core.team_match import same_fixture_teams
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_BASE = "https://sportsapicdn-desktop.betking.com/api"
_HEADERS = {"Referer": "https://www.betking.com/sports/s/event/football", "Accept": "application/json"}

# BetKing OddsTypeID -> (canonical market_type, specifier key)
_MARKET_TYPES: dict[int, tuple[str, str]] = {
    110: ("1x2", ""),
    146: ("double_chance", ""),
    160: ("total_goals", "total"),
    302: ("both_teams_score", ""),
    147: ("draw_no_bet", ""),
    10973: ("1st_half_1x2", ""),
}

_OUTCOME_ALIAS = {
    "1": "home", "x": "draw", "2": "away",
    "1x": "1x", "12": "12", "x2": "x2",
    "yes": "yes", "no": "no", "gg": "yes", "ng": "no",
}

_CACHE: dict[str, Any] = {"at": 0.0, "events": None}
_TTL = 90.0


def _fmt_line(p: Any) -> str:
    try:
        f = float(p)
        return str(int(f)) if f == int(f) else "%g" % round(f, 3)
    except (TypeError, ValueError):
        return str(p)


def _outcome_key(name: str) -> str | None:
    s = (name or "").strip().lower()
    if s in _OUTCOME_ALIAS:
        return _OUTCOME_ALIAS[s]
    if s.startswith("over"):
        return "over"
    if s.startswith("under"):
        return "under"
    return None


class BetKingOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.BETKING]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=True,
            integration="full",
            notes="feeds/prematch/GetEvents (ExtProvIDItem = sr id); "
                  "alive-ng Socket.IO push",
        )

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """alive-ng Socket.IO push (same UOF stack as SportyBet), HTTP fallback."""
        from sportbetting.feeds.uof_feed import UOFOddsFeed

        uof = UOFOddsFeed(self.bookmaker)
        yield from uof.stream_market_boards(event, max_seconds=max_seconds)

    def offered_event_ids(self) -> set[str]:
        try:
            return set(self._items().keys())
        except Exception:
            return set()

    def _items(self) -> dict[str, dict]:
        now = time.time()
        if _CACHE["events"] is not None and now - _CACHE["at"] < _TTL:
            return _CACHE["events"]
        by_ext: dict[str, dict] = {}
        # fetch today + tomorrow (24h window)
        for offset in (0, 1):
            date = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=offset)).strftime("%Y-%m-%d")
            try:
                r = creq.get(f"{_BASE}/feeds/prematch/GetEvents/en/{date}/0/0/1",
                             headers=_HEADERS, impersonate="chrome", timeout=30)
                if r.status_code != 200:
                    continue
                j = r.json()
                for sport in j.get("AreaMatches") or []:
                    if sport.get("SportName") != "Football":
                        continue
                    for it in sport.get("Items") or []:
                        if isinstance(it, dict) and it.get("ExtProvIDItem"):
                            by_ext[str(it["ExtProvIDItem"])] = it
            except Exception:
                continue
        _CACHE["events"] = by_ext
        _CACHE["at"] = now
        return by_ext

    def _find_event(self, items: dict, event: EventRef) -> dict | None:
        if event.sr_match_id in items:
            return items[event.sr_match_id]
        for it in items.values():
            nm = it.get("ItemName") or ""
            names = [x.strip() for x in nm.split("-")]
            if len(names) == 2 and same_fixture_teams(event.home, event.away, names[0], names[1]):
                return it
        return None

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        items = self._items()
        ev = self._find_event(items, event)
        if not ev:
            raise RuntimeError(f"betking: event {event.sr_match_id} not found")
        boards: list[MarketBoard] = []
        for oc in ev.get("OddsCollection") or []:
            if not isinstance(oc, dict):
                continue
            ot = oc.get("OddsType") or {}
            pair = _MARKET_TYPES.get(int(ot.get("OddsTypeID") or 0))
            if not pair:
                continue
            mtype, spec_key = pair
            specifier: dict[str, str] = {}
            if spec_key:
                line = _fmt_line(oc.get("SpecialBetValue"))
                if line:
                    specifier[spec_key] = line
            board = MarketBoard(
                board_key=market_board_key(mtype, specifier),
                market_type=mtype, specifier=specifier, event=event,
            )
            for mo in oc.get("MatchOdds") or []:
                if not isinstance(mo, dict):
                    continue
                okey = _outcome_key(str((mo.get("OddAttribute") or {}).get("OddName") or ""))
                if not okey:
                    continue
                out = mo.get("Outcome") or {}
                try:
                    odds = float(out.get("OddOutcome"))
                except (TypeError, ValueError):
                    continue
                if odds <= 1.0:
                    continue
                q = OutcomeOdds(
                    outcome_key=okey, label=str((mo.get("OddAttribute") or {}).get("OddName") or okey),
                    decimal_odds=odds, bookmaker=BookmakerId.BETKING,
                    market_id=str(ot.get("OddsTypeID")), outcome_id=str(mo.get("MatchOddsID")),
                    fetched_at=time.time(),
                )
                board.outcomes.setdefault(okey, {})[BookmakerId.BETKING] = q
            if len(board.outcomes) >= 2:
                boards.append(board)
        return boards
