"""BetGr8 — browser-free REST + Socket.IO (EIO=4) push.

API (all via curl_cffi impersonate="chrome"):
  live list:   {api}/api/sb/pal/live/sport/en/1/1
  prematch:    {api}/api/sb/pal/sports/en/{tz}      (tree: E = events dict)
  detail:      {api}/api/sb/pal/event/en/{eventId}   (~1.4 MB, all markets)
WS: wss://ng.v3.push.betgr8.com/socket.io/?EIO=4&transport=websocket
  handshake: send "40", then 42["SPORT","30:en"], then 42["GROUPMKT","1:30:en:1"]
  -> 42["GROUPMKT", {isSnap, E:[events], O:{eventId:{marketKey:odds}}, ...}]
  The live GROUPMKT group only carries the 1X2 market (keys "1_1","1_2","1_3").

Detail payload: MKT = {marketId: {id,n,s:[{id,n,...}],...}},
                  O   = {"1_<marketId>": {"<marketId>_<outcomeId>[@line]": {"v": odds}}}
Template market ids: 1=1X2, 10=Double Chance, 11=Draw No Bet, 14=European Handicap,
17=Total, 18=Home Total, 19=Away Total, 27=Both Teams To Score.
"""
from __future__ import annotations

import json
import re
import threading
import time
from typing import Any, Iterator

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_API = "https://ng.api.betgr8.com"
_WS = "wss://ng.v3.push.betgr8.com/socket.io/?EIO=4&transport=websocket"
_HEADERS = {"Accept": "application/json", "Origin": "https://betgr8.com",
            "Referer": "https://betgr8.com/ng/"}
_SKIN = 30

# marketId -> (canonical type, outcome id -> canonical outcome key, spec key or "")
_DETAIL_MARKETS: dict[str, tuple[str, dict[str, str], str]] = {
    "1": ("1x2", {"1": "home", "2": "draw", "3": "away"}, ""),
    "10": ("double_chance", {"9": "1x", "10": "12", "11": "x2"}, ""),
    "11": ("draw_no_bet", {"4": "home", "5": "away"}, ""),
    "27": ("both_teams_score", {"74": "yes", "76": "no"}, ""),
    "17": ("total_goals", {"12": "over", "13": "under"}, "total"),
    "18": ("home_total_goals", {"12": "over", "13": "under"}, "total"),
    "19": ("away_total_goals", {"12": "over", "13": "under"}, "total"),
    "14": ("european_handicap", {"1711": "home", "1712": "draw", "1713": "away"}, "hcp"),
}

_NORM_RE = re.compile(r"[^a-z0-9]+")


def _norm(s: str) -> str:
    return _NORM_RE.sub("", (s or "").lower())


def _name_match(a: str, b: str) -> bool:
    a, b = _norm(a), _norm(b)
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) >= 4 and len(b) >= 4 and (a in b or b in a):
        return True
    # first word (e.g. "al-adalah" vs "al-adalah al-zulfi")
    fa, fb = a.split("-")[0] if "-" in a else a[:6], b.split("-")[0] if "-" in b else b[:6]
    return False


def _get_json(url: str, timeout: float = 30.0) -> dict:
    r = creq.get(url, impersonate="chrome", timeout=timeout, headers=_HEADERS)
    if r.status_code != 200:
        raise RuntimeError(f"betgr8 HTTP {r.status_code} for {url[:110]}")
    return r.json()


class BetGr8OddsFeed(OddsFeed):
    def __init__(self) -> None:
        from sportbetting.core.bookmakers import BOOKMAKERS

        self.bookmaker = BOOKMAKERS[BookmakerId.BETGR8]
        self._lock = threading.Lock()
        self._live_index: list[dict] = []
        self._live_at: float = 0.0
        self._pre_index: dict[str, dict] = {}
        self._pre_at: float = 0.0
        self._eid_cache: dict[tuple, str | None] = {}

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_websocket_odds=True,
            has_http_snapshot=True,
            integration="full",
            notes="BetGr8 REST detail + Socket.IO GROUPMKT (1X2 push)",
        )

    # ------------------------------------------------------------------ #
    # indexes / id resolution
    # ------------------------------------------------------------------ #
    def _load_live_index(self, *, force: bool = False) -> list[dict]:
        if force or not self._live_index or time.time() - self._live_at > 60:
            j = _get_json(f"{_API}/api/sb/pal/live/sport/en/1/1")
            self._live_index = j.get("E") or []
            self._live_at = time.time()
        return self._live_index

    def _load_pre_index(self, *, force: bool = False) -> dict[str, dict]:
        if force or not self._pre_index or time.time() - self._pre_at > 120:
            j = _get_json(f"{_API}/api/sb/pal/sports/en/3")
            self._pre_index = j.get("E") or {}
            self._pre_at = time.time()
        return self._pre_index

    @staticmethod
    def _match_entry(e: dict, event: EventRef) -> bool:
        p = e.get("p") or {}
        pid = str(p.get("id") or "")
        sr = str(event.sr_match_id or "")
        if pid.startswith("sr:match:") and pid.split(":")[-1] == sr:
            return True
        br = str(e.get("brId") or "")
        if br.startswith("sr:match:") and br.split(":")[-1] == sr:
            return True
        n = e.get("n") or ""
        parts = [x.strip() for x in n.split("|v|")]
        if len(parts) == 2 and _name_match(parts[0], event.home) and _name_match(parts[1], event.away):
            return True
        return False

    def resolve_event_id(self, event: EventRef) -> str | None:
        key = (_norm(event.home), _norm(event.away), event.start_ts_ms, event.is_live)
        if key in self._eid_cache:
            return self._eid_cache[key]
        for force in (False, True):
            try:
                if event.is_live:
                    entries = self._load_live_index(force=force)
                else:
                    entries = list(self._load_pre_index(force=force).values())
            except Exception:
                entries = []
            for e in entries:
                if self._match_entry(e, event):
                    eid = str(e.get("id"))
                    self._eid_cache[key] = eid
                    return eid
            if not force:
                # refresh once if stale
                pass
        self._eid_cache[key] = None
        return None

    # ------------------------------------------------------------------ #
    # detail -> boards
    # ------------------------------------------------------------------ #
    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        eid = self.resolve_event_id(event)
        if not eid:
            raise RuntimeError(f"betgr8: no event id for {event.home} v {event.away}")
        if event.is_live:
            data = _get_json(f"{_API}/api/sb/pal/live/event/en/{eid}")
        else:
            data = _get_json(f"{_API}/api/sb/pal/event/en/{eid}")
        return self._boards_from_detail(data, event, eid, fetched_at=time.time())

    def _boards_from_detail(
        self, data: dict, event: EventRef, eid: str, *, fetched_at: float,
    ) -> list[MarketBoard]:
        mkt = data.get("MKT") or {}
        odds_by_market = data.get("O") or {}
        boards: list[MarketBoard] = []
        for mid, mapping in _DETAIL_MARKETS.items():
            mdef = mkt.get(mid)
            if not mdef:
                continue
            mtype, out_map, spec_key = mapping
            blobs = odds_by_market.get(f"1_{mid}")
            if not blobs:
                continue
            by_spec: dict[str, dict[str, float]] = {}
            for okey, od in blobs.items():
                if not isinstance(od, dict):
                    continue
                try:
                    odds = float(od.get("v"))
                except (TypeError, ValueError):
                    continue
                if odds <= 1.0:
                    continue
                body = str(okey)
                if body.startswith(mid + "_"):
                    body = body[len(mid) + 1:]
                line = ""
                if "@" in body:
                    body, line = body.split("@", 1)
                    line = line.split("_")[0]
                oid = body.split("_")[0]
                okeyc = out_map.get(oid)
                if not okeyc:
                    continue
                by_spec.setdefault(line, {})[okeyc] = odds
            for line, outs in by_spec.items():
                spec: dict[str, str] = {}
                if spec_key and line:
                    spec[spec_key] = line
                if len(outs) < 2:
                    continue
                board = MarketBoard(
                    board_key=market_board_key(mtype, spec),
                    market_type=mtype, specifier=spec, event=event,
                )
                for okey, odds in outs.items():
                    board.outcomes.setdefault(okey, {})[self.bookmaker.id] = OutcomeOdds(
                        outcome_key=okey, label=okey, decimal_odds=odds,
                        bookmaker=self.bookmaker.id, market_id=str(mid),
                        outcome_id=okey, fetched_at=fetched_at,
                    )
                boards.append(board)
        return boards

    # ------------------------------------------------------------------ #
    # live push (Socket.IO GROUPMKT — 1X2 for all live football events)
    # ------------------------------------------------------------------ #
    def _open_socket(self):
        ws = creq.WebSocket()
        ws.connect(_WS, headers=_HEADERS, impersonate="chrome", timeout=20)
        ws.send_str("40")
        ws.send_str('42["SPORT","30:en"]')
        ws.send_str('42["GROUPMKT","1:30:en:1"]')
        return ws

    @staticmethod
    def _parse_socket_msg(raw: Any):
        if isinstance(raw, tuple):
            raw = raw[0]
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", "replace")
        if not isinstance(raw, str):
            return None, None
        if raw.startswith("42"):
            try:
                arr = json.loads(raw[2:])
            except Exception:
                return None, None
            if isinstance(arr, list) and len(arr) >= 2 and arr[0] == "GROUPMKT":
                return "GROUPMKT", arr[1]
        return None, raw

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0) -> Iterator[list[MarketBoard]]:
        if not event.is_live:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return
        try:
            ws = self._open_socket()
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return
        end = time.time() + max_seconds
        events: dict[str, dict] = {}
        odds: dict[str, dict[str, float]] = {}
        our_id: str | None = self.resolve_event_id(event)
        try:
            while time.time() < end:
                try:
                    raw = ws.recv()
                except Exception:
                    continue
                kind, payload = self._parse_socket_msg(raw)
                if kind != "GROUPMKT" or not isinstance(payload, dict):
                    continue
                if payload.get("E"):
                    for e in payload["E"]:
                        if isinstance(e, dict) and e.get("id") is not None:
                            events[str(e["id"])] = e
                if payload.get("O"):
                    for eid, mk in payload["O"].items():
                        if not isinstance(mk, dict):
                            continue
                        bucket = odds.setdefault(str(eid), {})
                        for k, od in mk.items():
                            if isinstance(od, dict) and od.get("v") is not None:
                                try:
                                    bucket[str(k)] = float(od["v"])
                                except (TypeError, ValueError):
                                    pass
                if our_id is None:
                    for eid, e in events.items():
                        if self._match_entry(e, event):
                            our_id = eid
                            break
                if our_id is None or our_id not in odds:
                    continue
                outs: dict[str, float] = {}
                for k, v in odds[our_id].items():
                    # live GROUPMKT keys: "1_1","1_2","1_3" = 1X2 home/draw/away
                    for oid, okey in (("1", "home"), ("2", "draw"), ("3", "away")):
                        if k == f"1_{oid}" and v > 1.0:
                            outs[okey] = v
                if len(outs) >= 2:
                    board = MarketBoard(board_key=market_board_key("1x2", {}),
                                        market_type="1x2", specifier={}, event=event)
                    for okey, o in outs.items():
                        board.outcomes.setdefault(okey, {})[self.bookmaker.id] = OutcomeOdds(
                            outcome_key=okey, label=okey, decimal_odds=o,
                            bookmaker=self.bookmaker.id, market_id="1",
                            outcome_id=okey, fetched_at=time.time())
                    yield [board]
        finally:
            try:
                ws.close()
            except Exception:
                pass

    def match_url(self, event: EventRef) -> str | None:
        eid = self.resolve_event_id(event)
        if not eid:
            return None
        return f"https://betgr8.com/ng/event/{eid}"
