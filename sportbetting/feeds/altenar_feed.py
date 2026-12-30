"""Altenar-platform books (NairaBet, AccessBet) — widget JSON feed.

The sportsbook page calls the shared Altenar frontend:

  GET /api/widget/GetUpcoming?culture=en-GB&integration=<brand>&countryCode=NG...
  GET /api/widget/GetLivenow?  ...

Response is normalized: ``events[]`` (id, name "Home vs. Away", marketIds,
competitorIds, startDate), ``markets[]`` (id, name, typeId, oddIds),
``odds[]`` (id, name, price, competitorId), ``competitors[]`` (id, name).
Match identity is by team name (Altenar uses its own ``fp32_ar:match:*`` ids).
"""
from __future__ import annotations

import json
import re
import time
import uuid
from typing import Any
from urllib.parse import urlparse

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.core.team_match import norm_team_name, same_fixture_teams
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_BASE = "https://sb2frontend-altenar2.biahosted.com"
_HEADERS = {"Referer": "https://www.nairabet.com/", "Accept": "application/json"}
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")

# Altenar market typeId -> canonical (market_type, specifier key)
_MARKET_TYPES: dict[int, tuple[str, str]] = {
    1: ("1x2", ""),
    10: ("double_chance", ""),
    11: ("draw_no_bet", ""),
    18: ("total_goals", "total"),
    29: ("both_teams_score", ""),
}

_CACHE: dict[str, Any] = {"at": 0.0, "data": None}
_TTL = 60.0


def _fmt_line(p: Any) -> str:
    try:
        f = float(p)
        return str(int(f)) if f == int(f) else "%g" % round(f, 3)
    except (TypeError, ValueError):
        return str(p)


class AltenarOddsFeed(OddsFeed):
    def __init__(self, bookmaker: Bookmaker, *, integration: str, referer: str):
        self.bookmaker = bookmaker
        self.integration = integration
        self.referer = referer

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=True,
            integration="full",
            notes=f"Altenar widget feed + JSON WS push (integration={self.integration})",
        )

    def _params(self) -> dict[str, str]:
        return {"culture": "en-GB", "timezoneOffset": "-180", "integration": self.integration,
                "deviceType": "1", "numFormat": "en-GB", "countryCode": "NG"}

    def _snapshot(self) -> dict:
        now = time.time()
        if _CACHE["data"] is not None and now - _CACHE["at"] < _TTL:
            return _CACHE["data"]
        h = dict(_HEADERS)
        h["Referer"] = self.referer
        merged: dict[str, list] = {}
        for path in ("/api/widget/GetUpcoming", "/api/widget/GetLivenow"):
            try:
                r = creq.get(_BASE + path, params=self._params(), headers=h,
                             impersonate="chrome", timeout=30)
                if r.status_code != 200:
                    continue
                j = r.json()
                for key in ("events", "markets", "odds", "competitors"):
                    merged.setdefault(key, [])
                    v = j.get(key) or []
                    if isinstance(v, list):
                        merged[key].extend(v)
            except Exception:
                continue
        _CACHE["data"] = merged
        _CACHE["at"] = now
        return merged

    def _find_event(self, data: dict, event: EventRef) -> dict | None:
        comp_by_id = {c.get("id"): c for c in data.get("competitors") or [] if isinstance(c, dict)}
        for ev in data.get("events") or []:
            if not isinstance(ev, dict):
                continue
            names = re.split(r"\s+vs\.?\s+", ev.get("name") or "", maxsplit=1, flags=re.I)
            if len(names) == 2 and same_fixture_teams(event.home, event.away, names[0].strip(), names[1].strip()):
                return ev
            # also match by competitor names
            cids = ev.get("competitorIds") or []
            cnames = [comp_by_id.get(c, {}).get("name") or "" for c in cids]
            if len(cnames) >= 2 and same_fixture_teams(event.home, event.away, cnames[0], cnames[1]):
                return ev
        return None

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        data = self._snapshot()
        ev = self._find_event(data, event)
        if not ev:
            raise RuntimeError(f"{self.bookmaker.id}: event not found for {event.home} v {event.away}")
        mk_by_id = {m.get("id"): m for m in data.get("markets") or [] if isinstance(m, dict)}
        odd_by_id = {o.get("id"): o for o in data.get("odds") or [] if isinstance(o, dict)}
        comp_by_id = {c.get("id"): c for c in data.get("competitors") or [] if isinstance(c, dict)}
        cids = ev.get("competitorIds") or []
        home = comp_by_id.get(cids[0], {}).get("name") if len(cids) > 0 else None
        away = comp_by_id.get(cids[1], {}).get("name") if len(cids) > 1 else None

        boards: list[MarketBoard] = []
        for mid in ev.get("marketIds") or []:
            m = mk_by_id.get(mid)
            if not m:
                continue
            pair = _MARKET_TYPES.get(int(m.get("typeId") or 0))
            if not pair:
                continue
            mtype, spec_key = pair
            by_line: dict[str, dict[str, OutcomeOdds]] = {}
            for oid in m.get("oddIds") or []:
                o = odd_by_id.get(oid)
                if not o:
                    continue
                name = str(o.get("name") or "")
                okey, line = _outcome_key(mtype, name, home or event.home, away or event.away)
                if not okey:
                    continue
                try:
                    price = float(o.get("price"))
                except (TypeError, ValueError):
                    continue
                if price <= 1.0:
                    continue
                q = OutcomeOdds(
                    outcome_key=okey, label=name, decimal_odds=price,
                    bookmaker=self.bookmaker.id, market_id=str(m.get("id")),
                    outcome_id=str(o.get("id")), fetched_at=time.time(),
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
                    board.outcomes.setdefault(okey, {})[self.bookmaker.id] = q
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """Altenar JSON WebSocket push (wss://<site>/ws/), HTTP fallback."""
        from curl_cffi.requests import WebSocket

        try:
            data = self._snapshot()
            ev = self._find_event(data, event)
            if not ev:
                raise RuntimeError("event not found")
            match_id = str(ev.get("id") or "")
            comp_by_id = {c.get("id"): c for c in data.get("competitors") or [] if isinstance(c, dict)}
            cids = ev.get("competitorIds") or []
            home = comp_by_id.get(cids[0], {}).get("name") or event.home if cids else event.home
            away = comp_by_id.get(cids[1], {}).get("name") or event.away if len(cids) > 1 else event.away
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        ws_url = f"wss://{urlparse(self.referer).netloc}/ws/"
        ws = WebSocket()
        try:
            ws.connect(ws_url, impersonate="chrome",
                       headers={"Origin": self.referer, "User-Agent": _UA}, timeout=20)
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        try:
            ws.send_str(json.dumps({"subscribe": {
                "internalId": f"{int(time.time() * 1000)}-{uuid.uuid4().hex[:6]}",
                "object": "match", "ids": match_id,
            }}, separators=(",", ":")))
            end = time.time() + max_seconds
            state: dict[str, dict] = {}
            while time.time() < end:
                try:
                    raw = ws.recv()
                except Exception:
                    continue
                if isinstance(raw, tuple):
                    raw = raw[0]
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "replace")
                if not isinstance(raw, str):
                    continue
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                for msg in (obj.get("messages") or []):
                    if not isinstance(msg, dict):
                        continue
                    if msg.get("object") == "match":
                        comps = msg.get("competitors") or []
                        if len(comps) >= 2:
                            home, away = comps[0], comps[1]
                        continue
                    if msg.get("object") != "market":
                        continue
                    mid = str(msg.get("id"))
                    if msg.get("deleted"):
                        state.pop(mid, None)
                        continue
                    if str(msg.get("matchId")) != match_id:
                        continue
                    state[mid] = msg
                boards = [b for m in state.values()
                          if (b := self._ws_market_to_board(m, event, home, away))]
                if boards:
                    yield boards
        finally:
            try:
                ws.close()
            except Exception:
                pass

    def _ws_market_to_board(self, m: dict, event: EventRef, home: str, away: str) -> MarketBoard | None:
        """Map a WS market message to a canonical MarketBoard (outcome-name heuristic)."""
        special = str(m.get("special") or "")
        outs: list[tuple[str, float]] = []
        for s in (m.get("selections") or []):
            try:
                odds = float(s.get("odds"))
            except (TypeError, ValueError):
                continue
            if odds <= 1.0:
                continue
            outs.append((str(s.get("outcome") or ""), odds))
        okeys = {o for o, _ in outs}
        mtype, spec, legs = None, {}, []
        if okeys == {"Over", "Under"}:
            mtype, spec = "total_goals", {"total": _fmt_line(special)}
            legs = [("over", "Over"), ("under", "Under")]
        elif okeys == {"1", "X", "2"}:
            mtype = "1x2"
            legs = [("home", "1"), ("draw", "X"), ("away", "2")]
        elif okeys == {"1", "2"} and special:
            mtype, spec = "asian_handicap", {"hcp": _fmt_line(special)}
            legs = [("home", "1"), ("away", "2")]
        elif okeys == {"Yes", "No"}:
            mtype = "both_teams_score"
            legs = [("yes", "Yes"), ("no", "No")]
        elif okeys == {"1X", "12", "X2"}:
            mtype = "double_chance"
            legs = [("1x", "1X"), ("12", "12"), ("x2", "X2")]
        if not mtype or len(outs) != len(legs):
            return None
        by_name = {o: v for o, v in outs}
        board = MarketBoard(board_key=market_board_key(mtype, spec),
                            market_type=mtype, specifier=spec, event=event)
        for okey, oname in legs:
            odds = by_name.get(oname)
            if odds is None:
                return None
            board.outcomes.setdefault(okey, {})[self.bookmaker.id] = OutcomeOdds(
                outcome_key=okey, label=oname, decimal_odds=odds,
                bookmaker=self.bookmaker.id, market_id=str(m.get("id")),
                outcome_id=oname, fetched_at=time.time(),
            )
        return board if len(board.outcomes) >= 2 else None


def _outcome_key(mtype: str, name: str, home: str, away: str) -> tuple[str | None, str]:
    s = (name or "").strip()
    sl = s.lower()
    if mtype == "1x2":
        if sl in ("x", "draw"):
            return "draw", ""
        if _norm(s) == _norm(home):
            return "home", ""
        if _norm(s) == _norm(away):
            return "away", ""
    if mtype == "draw_no_bet":
        if _norm(s) == _norm(home):
            return "home", ""
        if _norm(s) == _norm(away):
            return "away", ""
    if mtype == "double_chance":
        h, a, d = _norm(home), _norm(away), "draw"
        ls = _norm(s)
        if h in ls and d in ls:
            return "1x", ""
        if h in ls and a in ls:
            return "12", ""
        if a in ls and d in ls:
            return "x2", ""
    if mtype == "both_teams_score":
        if sl == "yes":
            return "yes", ""
        if sl == "no":
            return "no", ""
    if mtype == "total_goals":
        m = re.match(r"(over|under)\s*([\d.]+)", sl)
        if m:
            return m.group(1), _fmt_line(m.group(2))
    return None, ""


def _norm(s: str) -> str:
    return "".join(c for c in (s or "").lower() if c.isalnum())


def altenar_feed_for(book_id: BookmakerId) -> AltenarOddsFeed:
    from sportbetting.core.bookmakers import BOOKMAKERS

    config = {
        BookmakerId.NAIRABET: ("nairabet", "https://www.nairabet.com/"),
        BookmakerId.ACCESSBET: ("nairabet", "https://www.accessbet.com/"),
    }
    integration, referer = config[book_id]
    return AltenarOddsFeed(BOOKMAKERS[book_id], integration=integration, referer=referer)
