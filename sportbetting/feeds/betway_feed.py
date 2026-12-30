"""BetWay NG — BetBook normalized feed (events/markets/outcomes/prices).

The sportsbook page calls:
  GET /br/_apis/sport/v1/BetBook/Highlights/?countryCode=NG&sportId=soccer
      &Skip=0&Take=...&cultureCode=en-US&isEsport=false&boostedOnly=false
      &marketTypes=[Win/Draw/Win]&marketTypes=[Double Chance]&marketTypes=Total Goals ...

Response is a normalized join: ``events[]`` (eventId == **Sportradar id**,
homeTeam/awayTeam), ``markets[]`` (marketId, eventId, name, marketTypeCName,
handicap), ``outcomes[]`` (outcomeId, marketId, eventId, name, handicap) and
``prices[]`` (outcomeId -> priceDecimal).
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

_BASE = "https://feeds-roa2.betwayafrica.com/br/_apis/sport/v1/BetBook"
_HEADERS = {
    "Referer": "https://www.betway.com.ng/sport/soccer",
    "Origin": "https://www.betway.com.ng",
    "Accept": "application/json",
}

# marketTypes requested — exact BetWay display strings (bracketing is significant)
_MARKET_TYPES = [
    "[Win/Draw/Win]", "[Double Chance]", "Total Goals",
    "[Both Teams To Score]", "[Draw No Bet]",
]

# BetWay marketTypeCName -> canonical (market_type, specifier key)
_MARKET_MAP: dict[str, tuple[str, str]] = {
    "win-draw-win": ("1x2", ""),
    "1x2": ("1x2", ""),
    "double-chance": ("double_chance", ""),
    "double chance": ("double_chance", ""),
    "total": ("total_goals", "total"),
    "total goals": ("total_goals", "total"),
    "both teams to score": ("both_teams_score", ""),
    "btts": ("both_teams_score", ""),
    "draw no bet": ("draw_no_bet", ""),
    "draw-no-bet": ("draw_no_bet", ""),
    "odd/even": ("odd_even", ""),
    "odd-even": ("odd_even", ""),
    "handicap": ("european_handicap", "hcp"),
    "home team total": ("home_total_goals", "total"),
    "away team total": ("away_total_goals", "total"),
    "half time/full time": ("ht_ft", ""),
    "half-time/full-time": ("ht_ft", ""),
}

_OUTCOME_ALIAS = {
    "home": "home", "draw": "draw", "away": "away",
    "1": "home", "x": "draw", "2": "away",
    "1x": "1x", "x2": "x2", "12": "12",
    "yes": "yes", "no": "no",
    "odd": "odd", "even": "even",
    "home or draw": "1x", "draw or away": "x2", "home or away": "12",
}


def _norm(name: str) -> str:
    return "".join(c for c in (name or "").lower() if c.isalnum())


def _outcome_key(name: str, home: str, away: str) -> str | None:
    s = (name or "").strip().lower()
    if s in _OUTCOME_ALIAS:
        return _OUTCOME_ALIAS[s]
    if s.startswith("over"):
        return "over"
    if s.startswith("under"):
        return "under"
    # team-name outcomes (1X2, draw no bet)
    if _norm(s) == _norm(home):
        return "home"
    if _norm(s) == _norm(away):
        return "away"
    if s == "draw":
        return "draw"
    return None

_CACHE: dict[str, Any] = {"at": 0.0, "data": None}
_TTL = 45.0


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


class BetWayOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.BETWAY]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=True,
            integration="full",
            notes="BetBook Highlights (normalized events/markets/outcomes/prices)",
        )

    def offered_event_ids(self) -> set[str]:
        try:
            return {str(e.get("eventId")) for e in self._snapshot().get("events") or []
                    if e.get("eventId") is not None}
        except Exception:
            return set()

    def _snapshot(self) -> dict:
        now = time.time()
        if _CACHE["data"] is not None and now - _CACHE["at"] < _TTL:
            return _CACHE["data"]
        params: list[tuple[str, str]] = [
            ("countryCode", "NG"), ("sportId", "soccer"), ("Skip", "0"), ("Take", "200"),
            ("cultureCode", "en-US"), ("isEsport", "false"), ("boostedOnly", "false"),
        ]
        for mt in _MARKET_TYPES:
            params.append(("marketTypes", mt))
        r = creq.get(_BASE + "/Highlights/", params=params, headers=_HEADERS,
                     impersonate="chrome", timeout=30)
        if r.status_code != 200:
            raise RuntimeError(f"betway HTTP {r.status_code}")
        data = r.json()
        _CACHE["data"] = data
        _CACHE["at"] = now
        return data

    def _find_event(self, data: dict, event: EventRef) -> dict | None:
        for ev in data.get("events") or []:
            if str(ev.get("eventId") or "") == event.sr_match_id:
                return ev
        for ev in data.get("events") or []:
            h, a = ev.get("homeTeam") or "", ev.get("awayTeam") or ""
            if h and a and same_fixture_teams(event.home, event.away, h, a):
                return ev
        return None

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        data = self._snapshot()
        ev = self._find_event(data, event)
        if not ev:
            raise RuntimeError(f"betway: event {event.sr_match_id} not in BetBook")
        eid = ev.get("eventId")
        home = ev.get("homeTeam") or event.home
        away = ev.get("awayTeam") or event.away

        price_by_outcome = {str(p.get("outcomeId")): p for p in data.get("prices") or []}
        markets = [m for m in data.get("markets") or [] if str(m.get("eventId")) == str(eid)]
        outcomes = [o for o in data.get("outcomes") or [] if str(o.get("eventId")) == str(eid)]
        by_market: dict[str, list[dict]] = {}
        for o in outcomes:
            by_market.setdefault(str(o.get("marketId")), []).append(o)

        boards: list[MarketBoard] = []
        for m in markets:
            pair = _MARKET_MAP.get(str(m.get("marketTypeCName") or m.get("name") or "").lower())
            if not pair:
                continue
            mtype, spec_key = pair
            rows = by_market.get(str(m.get("marketId")), [])
            by_line: dict[str, dict[str, OutcomeOdds]] = {}
            for o in rows:
                name = (o.get("name") or "").strip()
                okey = _outcome_key(name, home, away)
                if not okey:
                    continue
                price = price_by_outcome.get(str(o.get("outcomeId")))
                if not price:
                    continue
                try:
                    odds = float(price.get("priceDecimal"))
                except (TypeError, ValueError):
                    continue
                if odds <= 1.0:
                    continue
                line = _fmt_line(o.get("handicap"))
                q = OutcomeOdds(
                    outcome_key=okey,
                    label=str(o.get("displayName") or o.get("name") or okey),
                    decimal_odds=odds,
                    bookmaker=BookmakerId.BETWAY,
                    market_id=str(m.get("marketId")),
                    outcome_id=str(o.get("outcomeId")),
                    fetched_at=time.time(),
                )
                by_line.setdefault(line, {}).setdefault(okey, q)
            for line, outs in by_line.items():
                specifier: dict[str, str] = {}
                if spec_key and line:
                    specifier[spec_key] = line
                board = MarketBoard(
                    board_key=market_board_key(mtype, specifier),
                    market_type=mtype, specifier=specifier, event=event,
                )
                for okey, q in outs.items():
                    board.outcomes.setdefault(okey, {})[BookmakerId.BETWAY] = q
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """SignalR odds stream: initial HTTP snapshot + live ``DisplayPriceUpdateAsync``."""
        try:
            import websocket
        except ImportError:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        boards = self.fetch_market_boards(event)
        if not boards:
            return
        yield boards  # initial HTTP snapshot immediately
        # outcome_id -> list of (board, outcome_key) for in-place odds updates
        index: dict[str, list[tuple[MarketBoard, str]]] = {}
        for b in boards:
            for okey, by_book in b.outcomes.items():
                q = by_book.get(BookmakerId.BETWAY)
                if q and q.outcome_id:
                    index.setdefault(q.outcome_id, []).append((b, okey))

        HUB = "wss://feeds-roa2.betwayafrica.com/br/_apis/public-hub/synapse-hub"
        ws = websocket.create_connection(
            HUB, timeout=20,
            header=["Origin: https://www.betway.com.ng", "User-Agent: Mozilla/5.0"],
        )
        ws.settimeout(1.0)

        def send(obj):
            ws.send(json.dumps(obj, separators=(",", ":")) + "\x1e")

        try:
            send({"protocol": "json", "version": 1})
            for i, target in enumerate(("SubscribeToEventUpdates",
                                        "SubscribeToBetBookEventUpdates",
                                        "SubscribeToEvent")):
                send({"type": 1, "invocationId": str(i + 1), "target": target,
                      "arguments": [{"eventIds": [int(event.sr_match_id)]}]})
            end = time.time() + max_seconds
            while time.time() < end:
                try:
                    raw = ws.recv()
                except Exception:
                    continue
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "replace")
                for part in raw.split("\x1e"):
                    part = part.strip()
                    if not part or part == "{}":
                        continue
                    try:
                        msg = json.loads(part)
                    except json.JSONDecodeError:
                        continue
                    if msg.get("type") == 6:
                        send({"type": 6})
                        continue
                    if "PriceUpdate" not in str(msg.get("target") or ""):
                        continue
                    for arg in msg.get("arguments") or []:
                        if not isinstance(arg, dict):
                            continue
                        oid = str(arg.get("outcomeId"))
                        new_price = arg.get("priceDecimal")
                        if oid in index and new_price:
                            for b, okey in index[oid]:
                                b.outcomes[okey][BookmakerId.BETWAY].decimal_odds = float(new_price)
                    yield boards
        finally:
            try:
                ws.close()
            except Exception:
                pass
