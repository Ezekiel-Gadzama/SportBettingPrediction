"""ForteBet NG — custom offer API.

POST /api/web/v1/offer/full_offer  ->  {"data":{"event":{...}, "competitors":{...},
"markets":{...}, "market_list":{...}}}

Events are keyed ``MA<sr_id>`` (e.g. ``MA72221536``) — the same Sportradar id
as SportyBet/MSport.  The default payload carries the ``1`` "Full Time Result"
market per event (1X2 + double-chance outcomes together).  Full-depth markets
are a follow-up (per-event endpoint TBD).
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

_BASE = "https://www.fortebet.ng"
_HEADERS = {
    "Referer": "https://www.fortebet.ng/",
    "Origin": "https://www.fortebet.ng",
    "Content-Type": "application/json",
    "Accept": "application/json, text/plain, */*",
}

# market type id -> list of (canonical market_type, outcome_id -> outcome_key)
_MARKET_SPLIT: dict[int, list[tuple[str, dict[int, str]]]] = {
    1: [
        ("1x2", {1: "home", 2: "draw", 3: "away"}),
        ("double_chance", {200002: "1x", 200003: "12", 200004: "x2"}),
    ],
    # "Match Winner" (2-way home/away; draw is void) — DNB-like, not a standalone arb
    186: [("draw_no_bet", {4: "home", 5: "away"})],
    219: [("draw_no_bet", {4: "home", 5: "away"})],
    29: [("both_teams_score", {74: "yes", 76: "no"})],
    11: [("draw_no_bet", {4: "home", 5: "away"})],
    18: [("total_goals", {12: "over", 13: "under"})],
    68: [("1st_half_total_goals", {12: "over", 13: "under"})],
    60: [("1st_half_1x2", {1: "home", 2: "draw", 3: "away"})],
    47: [("ht_ft", {418: "1/1", 424: "X/1", 430: "2/1", 420: "1/X", 426: "X/X",
                   432: "2/X", 422: "1/2", 428: "X/2", 434: "2/2"})],
}

_CACHE: dict[str, Any] = {"at": 0.0, "data": None}
_TTL = 90.0


class ForteBetOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.FORTEBET]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=True,
            integration="partial",
            notes="full_offer (1X2 + double chance per event; full markets TBD)",
        )

    def offered_event_ids(self) -> set[str]:
        try:
            ev = self._snapshot().get("event") or {}
            return {k[2:] for k in ev if isinstance(k, str) and k.startswith("MA")}
        except Exception:
            return set()

    def _snapshot(self) -> dict:
        now = time.time()
        if _CACHE["data"] is not None and now - _CACHE["at"] < _TTL:
            return _CACHE["data"]
        r = creq.post(_BASE + "/api/web/v1/offer/full_offer", json=None, headers=_HEADERS,
                      impersonate="chrome", timeout=40)
        if r.status_code != 200:
            raise RuntimeError(f"fortebet HTTP {r.status_code}")
        data = r.json().get("data") or {}
        _CACHE["data"] = data
        _CACHE["at"] = now
        return data

    def _find_event(self, data: dict, event: EventRef) -> dict | None:
        # exact sr id key
        ev = (data.get("event") or {}).get(f"MA{event.sr_match_id}")
        if ev:
            return ev
        comps = data.get("competitors") or {}
        for key, ev in (data.get("event") or {}).items():
            if not isinstance(ev, dict):
                continue
            cids = ev.get("competitors") or []
            names = [comps.get(c, {}).get("name") or "" for c in cids]
            if len(names) >= 2 and same_fixture_teams(event.home, event.away, names[0], names[1]):
                return ev
        return None

    def _boards_from_data(self, data: dict, event: EventRef) -> list[MarketBoard]:
        ev = self._find_event(data, event)
        if not ev:
            return []
        ekey = f"MA{event.sr_match_id}"
        markets = data.get("markets") or {}
        event_markets = [m for m in markets.values()
                         if isinstance(m, dict) and m.get("eventId") == ekey]
        if not event_markets:
            event_markets = [m for m in markets.values()
                             if isinstance(m, dict) and m.get("eventId") in (ev.get("eventId"), event.sr_match_id)]
        boards: list[MarketBoard] = []
        for m in event_markets:
            mtype_id = int(m.get("marketId") or 0)
            splits = _MARKET_SPLIT.get(mtype_id)
            if not splits:
                continue
            odds_map = m.get("odds") or {}
            for mtype, out_map in splits:
                board = MarketBoard(
                    board_key=market_board_key(mtype, {}),
                    market_type=mtype, specifier={}, event=event,
                )
                for _odd_id, o in odds_map.items():
                    if not isinstance(o, dict):
                        continue
                    oid = int(o.get("outcomeId") or 0)
                    okey = out_map.get(oid)
                    if not okey:
                        continue
                    try:
                        odds = float(o.get("odds"))
                    except (TypeError, ValueError):
                        continue
                    if odds <= 1.0:
                        continue
                    q = OutcomeOdds(
                        outcome_key=okey, label=okey, decimal_odds=odds,
                        bookmaker=BookmakerId.FORTEBET, market_id=str(m.get("marketId")),
                        outcome_id=str(oid), fetched_at=time.time(),
                    )
                    board.outcomes.setdefault(okey, {})[BookmakerId.FORTEBET] = q
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        boards = self._boards_from_data(self._snapshot(), event)
        if not boards:
            raise RuntimeError(f"fortebet: event {event.sr_match_id} not found")
        return boards

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """Socket.IO /liveodds stream: join OFFER room, receive gzip full offer."""
        import base64
        import zlib

        from curl_cffi.requests import WebSocket

        url = "wss://www.fortebet.ng/socket.io/?EIO=4&transport=websocket"
        _UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")
        ws = WebSocket()
        try:
            ws.connect(url, headers=[f"User-Agent: {_UA}", "Accept-Language: en-GB,en;q=0.9"],
                       impersonate="chrome", timeout=25)
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        boards = self.fetch_market_boards(event)
        yield boards

        def send(pkt: str):
            try:
                ws.send_str(pkt)
            except Exception:
                pass

        end = time.time() + max_seconds
        try:
            while time.time() < end:
                try:
                    data, _op = ws.recv(timeout=1.0)
                except Exception:
                    continue
                if isinstance(data, bytes):
                    data = data.decode("utf-8", "replace")
                if data == "2":  # EIO4 ping
                    send("3")
                    continue
                if data.startswith("0"):  # open
                    send("40/liveodds,")
                    continue
                if data.startswith("40/liveodds"):  # namespace connected
                    send('42/liveodds,["join",{"room":"OFFER"}]')
                    continue
                if not data.startswith("42/liveodds"):
                    continue
                payload = data[len("42/liveodds,"):]
                try:
                    ev_arr = json.loads(payload)
                except Exception:
                    continue
                if not isinstance(ev_arr, list) or not ev_arr:
                    continue
                name, arg = ev_arr[0], ev_arr[1] if len(ev_arr) > 1 else None
                if name != "message" or not isinstance(arg, str) or not arg.startswith("ZB64"):
                    continue
                try:
                    gz = base64.b64decode(arg[5:])
                    offer = json.loads(zlib.decompress(gz).decode("utf-8"))
                except Exception:
                    continue
                # WS pushes deltas: live.update.odds = {oddId: {odds}}, live.update.event = {...}
                upd = ((offer.get("live") or {}).get("update") or {})
                odd_updates = upd.get("odds") or {}
                if odd_updates and _CACHE.get("data"):
                    for market in (_CACHE["data"].get("markets") or {}).values():
                        if not isinstance(market, dict):
                            continue
                        for odd_id, o in (market.get("odds") or {}).items():
                            if odd_id in odd_updates and isinstance(o, dict):
                                try:
                                    o["odds"] = float(odd_updates[odd_id].get("odds"))
                                except (TypeError, ValueError):
                                    pass
                b = self._boards_from_data(_CACHE.get("data") or {}, event)
                if b:
                    boards = b
                    yield boards
        finally:
            try:
                ws.close()
            except Exception:
                pass
