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

import base64
import json
import re
import time
from typing import Any

from curl_cffi import requests as creq
from curl_cffi.requests import WebSocket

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
_WS_URL = "wss://www.betano.ng/contenthub?platformType=1"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"
)
_LZ4_MAGIC = 0x184D2204


def _sr_id(ev: dict) -> str:
    return str(
        ev.get("betradarMatchId")
        or ev.get("betRadarMatchId")
        or ev.get("betRadarId")
        or ""
    )


def _live_overview() -> dict:
    now = time.time()
    cached = _CACHE.get("live_overview")
    if cached and now - _CACHE.get("live_overview_at", 0) < 8:
        return cached
    r = creq.get(
        _BASE + "/danae-webapi/api/live/overview/latest",
        params={
            "includeVirtuals": "true",
            "queryLanguageId": 1,
            "queryOperatorId": 15,
        },
        impersonate="chrome136",
        timeout=30,
        headers=_HEADERS,
    )
    if r.status_code != 200:
        raise RuntimeError(f"betano live overview HTTP {r.status_code}")
    data = r.json()
    _CACHE["live_overview"] = data
    _CACHE["live_overview_at"] = now
    return data


def _markets_from_overview(overview: dict, ev: dict) -> list[dict]:
    markets_by_id = overview.get("markets") or {}
    sels_by_id = overview.get("selections") or {}
    out: list[dict] = []
    for mid in ev.get("marketIdList") or []:
        m = markets_by_id.get(str(mid)) or markets_by_id.get(mid)
        if not isinstance(m, dict):
            continue
        sels = []
        for sid in m.get("selectionIdList") or []:
            sel = sels_by_id.get(str(sid)) or sels_by_id.get(sid)
            if isinstance(sel, dict):
                sels.append(sel)
        mm = dict(m)
        mm["selections"] = sels
        out.append(mm)
    return out


def _lz4_decompress_block(src: bytes, prefix: bytes = b"") -> bytes:
    i = 0
    n = len(src)
    out = bytearray(prefix)
    start_len = len(out)
    while i < n:
        token = src[i]
        i += 1
        lit_len = token >> 4
        if lit_len == 15:
            while True:
                b = src[i]
                i += 1
                lit_len += b
                if b != 255:
                    break
        out.extend(src[i:i + lit_len])
        i += lit_len
        if i >= n:
            break
        offset = src[i] | (src[i + 1] << 8)
        i += 2
        match_len = (token & 15) + 4
        if (token & 15) == 15:
            while True:
                b = src[i]
                i += 1
                match_len += b
                if b != 255:
                    break
        start = len(out) - offset
        for _ in range(match_len):
            out.append(out[start])
            start += 1
    return bytes(out[start_len:] if prefix else out)


def _lz4_decompress_frame(buf: bytes) -> bytes:
    if len(buf) < 7:
        raise ValueError("short lz4 frame")
    magic = int.from_bytes(buf[0:4], "little")
    if magic != _LZ4_MAGIC:
        raise ValueError(f"bad lz4 magic {magic:#x}")
    flg = buf[4]
    i = 6
    if (flg >> 6) != 1:
        raise ValueError("unsupported lz4 version")
    block_indep = bool(flg & 0x20)
    has_block_checksum = bool(flg & 0x10)
    has_content_size = bool(flg & 0x08)
    has_content_checksum = bool(flg & 0x04)
    has_dict_id = bool(flg & 0x01)
    if has_content_size:
        i += 8
    if has_dict_id:
        i += 4
    i += 1  # header checksum
    out = bytearray()
    while True:
        block_size = int.from_bytes(buf[i:i + 4], "little")
        i += 4
        if block_size == 0:
            break
        uncompressed = bool(block_size & 0x80000000)
        block_size &= 0x7FFFFFFF
        block = buf[i:i + block_size]
        i += block_size
        if uncompressed:
            out.extend(block)
        elif block_indep or not out:
            out.extend(_lz4_decompress_block(block))
        else:
            out.extend(_lz4_decompress_block(block, bytes(out[-65536:])))
        if has_block_checksum:
            i += 4
    if has_content_checksum:
        i += 4
    return bytes(out)


def _decode_diff(arg: str) -> list:
    raw = base64.b64decode(arg)
    plain = _lz4_decompress_frame(raw)
    data = json.loads(plain.decode("utf-8"))
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return [data]
    return []


def _price_updates(diffs: list) -> dict[str, float]:
    """selection id -> decimal price from Betano live diffs."""
    out: dict[str, float] = {}
    for item in diffs:
        if not isinstance(item, dict):
            continue
        payload = item.get("payload") or {}
        changes = payload.get("selectionChanges") or {}
        if isinstance(changes, dict):
            for sels in changes.values():
                if not isinstance(sels, list):
                    continue
                for sel in sels:
                    if not isinstance(sel, dict) or sel.get("id") is None:
                        continue
                    try:
                        price = float(sel.get("price"))
                    except (TypeError, ValueError):
                        continue
                    if price > 1.0:
                        out[str(sel["id"])] = price
        market = payload.get("market") or payload.get("updatedMarket")
        if isinstance(market, dict):
            for sel in market.get("selections") or []:
                if not isinstance(sel, dict) or sel.get("id") is None:
                    continue
                try:
                    price = float(sel.get("price"))
                except (TypeError, ValueError):
                    continue
                if price > 1.0:
                    out[str(sel["id"])] = price
    return out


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
            has_websocket_odds=True,
            integration="full",
            notes="Kaizen HTTP snapshot + SignalR contenthub LZ4 diffs (betRadarMatchId = sr id)",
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
        if event.is_live:
            try:
                overview = _live_overview()
                for ev in (overview.get("events") or {}).values():
                    if not isinstance(ev, dict):
                        continue
                    if _sr_id(ev) == event.sr_match_id or str(ev.get("id") or "") == event.sr_match_id:
                        ev = dict(ev)
                        ev["_overview"] = True
                        return ev
                    if _teams_match(event, ev):
                        ev = dict(ev)
                        ev["_overview"] = True
                        return ev
            except Exception:
                pass
        try:
            j = _get(_BASE + "/api/home/top-events-v2/")
            evs = ((j.get("data") or {}).get("topEventsV2") or {}).get("events") or {}
            for ev in evs.values():
                if _sr_id(ev) == event.sr_match_id or str(ev.get("id") or "") == event.sr_match_id:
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
                        if _sr_id(ev) == event.sr_match_id:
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
        if url.startswith("/live/") or ev.get("_overview") or event.is_live:
            overview = _live_overview()
            native = str(ev.get("id") or "")
            live_ev = (overview.get("events") or {}).get(native) or ev
            markets = _markets_from_overview(overview, live_ev)
            home, away = self._event_teams(live_ev)
            return self._boards_from_markets(markets, event, home, away, fetched_at=time.time())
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

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """HTTP snapshot, then SignalR ``NewLiveEventDiff`` price updates."""
        ev = self._find_event(event)
        if not ev or not ev.get("id"):
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return
        native_id = int(ev["id"])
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
                q = by_book.get(BookmakerId.BETANO)
                if q and q.outcome_id:
                    index.setdefault(q.outcome_id, []).append((b, okey))

        ws = WebSocket()
        try:
            ws.connect(
                _WS_URL,
                impersonate="chrome136",
                headers={
                    "Origin": _BASE,
                    "Referer": _BASE + "/live/",
                    "User-Agent": _UA,
                },
                timeout=20,
            )
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        def send(obj: dict) -> None:
            ws.send_str(json.dumps(obj, separators=(",", ":")) + "\x1e")

        try:
            ws.send_str('{"protocol":"json","version":1}\x1e')
            send({
                "target": "joinLiveOverviewGroupWithOptions",
                "arguments": [{"language": 1, "platformType": 1, "includeVirtuals": True}],
                "invocationId": "0",
                "type": 1,
            })
            send({
                "target": "joinLiveEventGroup",
                "arguments": [{
                    "platformType": 1,
                    "language": 1,
                    "includeEvent": True,
                    "IncludeMarkets": True,
                    "IncludeIncidents": True,
                    "eventIds": [native_id],
                }],
                "invocationId": "1",
                "type": 1,
            })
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
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "replace")
                changed = False
                for part in str(raw).split("\x1e"):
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
                    target = str(msg.get("target") or "")
                    if target not in ("NewLiveEventDiff", "NewLiveOverviewDiffs"):
                        continue
                    args = msg.get("arguments") or []
                    if not args or not isinstance(args[0], str):
                        continue
                    try:
                        diffs = _decode_diff(args[0])
                    except Exception:
                        continue
                    if target == "NewLiveOverviewDiffs":
                        diffs = [d for d in diffs if isinstance(d, dict) and int(d.get("eventId") or 0) == native_id]
                    updates = _price_updates(diffs)
                    now = time.time()
                    for oid, price in updates.items():
                        for b, okey in index.get(oid, []):
                            q = b.outcomes[okey][BookmakerId.BETANO]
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
