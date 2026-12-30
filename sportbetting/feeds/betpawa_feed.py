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
import struct
import time
from typing import Any

from curl_cffi import requests as creq
from curl_cffi.requests import WebSocket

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
_TTL = 30.0
_DETAIL_TTL = 5.0
_WS_URL = "wss://websockets.betpawa.com/rsocket"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"
)
_RSOCKET_SETUP = bytes.fromhex(
    "000000000400000100000000ea60000249f01c6d6573736167652f782e72736f636b65742e726f7574696e672e7630106170706c69636174696f6e2f6a736f6e"
)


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
            has_websocket_odds=True,
            integration="full",
            notes="sportsbook v4 HTTP snapshot + RSocket sportsbook_odds_proto protobuf push",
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
        now = time.monotonic()
        cached = _CACHE["detail"].get(event_id)
        if cached and now - cached[0] < _DETAIL_TTL:
            return cached[1]
        r = creq.get(f"{_BASE}/v4/events/{event_id}", headers=_HEADERS,
                     impersonate="chrome", timeout=25)
        if r.status_code != 200:
            raise RuntimeError(f"betpawa detail HTTP {r.status_code}")
        data = r.json()
        _CACHE["detail"][event_id] = (now, data)
        return data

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
        markets = detail.get("markets") or []
        return self._boards_from_markets(markets, event, fetched_at=time.time())

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """HTTP snapshot, then RSocket ``sportsbook_odds_proto`` price updates."""
        by_sr = self._events()
        ev = self._find_event(by_sr, event)
        if not ev or not ev.get("id"):
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return
        native_id = str(ev.get("id"))
        try:
            boards = self.fetch_market_boards(event)
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return
        if not boards:
            return
        yield boards
        index: dict[str, list[tuple[MarketBoard, str]]] = {}
        for b in boards:
            for okey, by_book in b.outcomes.items():
                q = by_book.get(BookmakerId.BETPAWA)
                if q and q.outcome_id:
                    index.setdefault(q.outcome_id, []).append((b, okey))

        ws = WebSocket()
        try:
            ws.connect(
                _WS_URL,
                impersonate="chrome",
                headers={
                    "Origin": "https://www.betpawa.ng",
                    "Referer": "https://www.betpawa.ng/",
                    "User-Agent": _UA,
                },
                timeout=20,
            )
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        try:
            ws.send_bytes(_RSOCKET_SETUP)
            hb = json.dumps({
                "eventKeys": ["heartbeat"], "compression": False,
                "brandIdentifier": "betpawa-nigeria", "proto": True,
            }, separators=(",", ":")).encode()
            odds = json.dumps({
                "eventKeys": [
                    f"sportsbook_odds_proto_id_{native_id}",
                    f"sportsbook_results_event_proto_id_{native_id}",
                ],
                "compression": False,
                "brandIdentifier": "betpawa-nigeria",
                "proto": True,
            }, separators=(",", ":")).encode()
            ws.send_bytes(_route_channel(1, "event.heartbeat.public.v2", hb))
            ws.send_bytes(bytes.fromhex("000000012840"))
            ws.send_bytes(_route_channel(3, "event.sportsbook.public.v2", odds))
            ws.send_bytes(bytes.fromhex("000000032840"))
            end = time.time() + max_seconds
            while time.time() < end:
                remain = end - time.time()
                if remain <= 0:
                    break
                try:
                    raw = ws.recv(timeout=min(1.0, remain))
                except Exception:
                    continue
                if isinstance(raw, tuple):
                    raw = raw[0]
                if not isinstance(raw, (bytes, bytearray)):
                    continue
                frame = _maybe_unwrap_curl_bytes(bytes(raw))
                if len(frame) >= 6:
                    ftype = (int.from_bytes(frame[4:6], "big") >> 10) & 0x3F
                    if ftype == 3:
                        try:
                            ws.send_bytes(frame)
                        except Exception:
                            pass
                updates = _odds_updates_from_frame(frame)
                if not updates:
                    continue
                now = time.time()
                changed = False
                for oid, price in updates.items():
                    for b, okey in index.get(oid, []):
                        q = b.outcomes[okey][BookmakerId.BETPAWA]
                        if q.decimal_odds != price:
                            q.decimal_odds = price
                            q.fetched_at = now
                            changed = True
                if changed:
                    yield boards
        finally:
            try:
                ws.close()
            except Exception:
                pass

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


def _route_channel(stream_id: int, route: str, data: bytes) -> bytes:
    rb = route.encode()
    meta = bytes([len(rb)]) + rb
    hdr = stream_id.to_bytes(4, "big") + (0x1D00).to_bytes(2, "big")
    hdr += (0x7FFFFFFF).to_bytes(4, "big")
    hdr += len(meta).to_bytes(3, "big") + meta
    return hdr + data


def _pb_varint(buf: bytes, i: int) -> tuple[int, int]:
    val = 0
    shift = 0
    n = len(buf)
    while i < n:
        b = buf[i]
        i += 1
        val |= (b & 0x7F) << shift
        if b < 0x80:
            return val, i
        shift += 7
        if shift > 63:
            break
    raise ValueError("bad varint")


def _pb_fields(buf: bytes):
    i = 0
    n = len(buf)
    while i < n:
        key, i = _pb_varint(buf, i)
        fn, wt = key >> 3, key & 7
        if wt == 0:
            val, i = _pb_varint(buf, i)
            yield fn, wt, val
        elif wt == 1:
            yield fn, wt, buf[i:i + 8]
            i += 8
        elif wt == 5:
            yield fn, wt, buf[i:i + 4]
            i += 4
        elif wt == 2:
            ln, i = _pb_varint(buf, i)
            yield fn, wt, buf[i:i + ln]
            i += ln
        else:
            return


def _unwrap_curl_bytes(buf: bytes) -> bytes:
    """curl_cffi may UTF-8-expand raw WS bytes (0x8f -> c2 8f). Reverse that."""
    if b"\xc2" not in buf and b"\xc3" not in buf:
        return buf
    out = bytearray()
    i = 0
    n = len(buf)
    changed = False
    while i < n:
        if i + 1 < n and buf[i] in (0xC2, 0xC3) and 0x80 <= buf[i + 1] <= 0xBF:
            out.append(((buf[i] & 0x1F) << 6) | (buf[i + 1] & 0x3F))
            i += 2
            changed = True
        else:
            out.append(buf[i])
            i += 1
    return bytes(out) if changed else buf


def _maybe_unwrap_curl_bytes(buf: bytes) -> bytes:
    """Unwrap only when curl_cffi expanded the frame into valid UTF-8."""
    try:
        buf.decode("utf-8")
    except UnicodeDecodeError:
        return buf
    return _unwrap_curl_bytes(buf)


def _parse_rsocket_json(frame: bytes) -> dict | None:
    i = frame.find(b"{")
    if i < 0:
        return None
    payload = frame[i:]
    for enc in ("utf-8", "latin1"):
        try:
            obj = json.loads(payload.decode(enc))
            if isinstance(obj, dict):
                return obj
        except Exception:
            continue
    return None


def _odds_updates_from_frame(frame: bytes) -> dict[str, float]:
    frame = _maybe_unwrap_curl_bytes(frame)
    obj = _parse_rsocket_json(frame)
    if not obj:
        return {}
    key = str(obj.get("key") or "")
    if "sportsbook_odds_proto_id_" not in key:
        return {}
    val = obj.get("value")
    if not isinstance(val, str):
        return {}
    blob = val.encode("latin1")
    out: dict[str, float] = {}
    try:
        for fn, wt, payload in _pb_fields(blob):
            if fn != 2 or wt != 2 or not isinstance(payload, (bytes, bytearray)):
                continue
            for mfn, mwt, market in _pb_fields(payload):
                if mfn != 3 or mwt != 2 or not isinstance(market, (bytes, bytearray)):
                    continue
                oid = None
                odds = None
                suspended = False
                for pfn, pwt, price in _pb_fields(market):
                    if pfn == 1 and pwt == 2 and isinstance(price, (bytes, bytearray)):
                        oid = price.decode("utf-8", "replace")
                    elif pfn == 2 and pwt == 1 and isinstance(price, (bytes, bytearray)) and len(price) == 8:
                        odds = struct.unpack("<d", price)[0]
                    elif pfn == 3 and pwt == 0:
                        suspended = bool(price)
                if oid and odds and odds > 1.0 and not suspended:
                    out[oid] = float(odds)
    except Exception:
        return {}
    return out

