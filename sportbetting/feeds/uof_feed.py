"""Sportradar UOF-style factsCenter books (SportyBet, Bet9ja, BetKing, MSport…)."""
from __future__ import annotations

import time
from typing import Any
from urllib.parse import quote

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.markets import boards_from_uof_event
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.feeds.base import FeedCapabilities, OddsFeed


class UOFOddsFeed(OddsFeed):
    def __init__(self, bookmaker: Bookmaker):
        if not bookmaker.uof_api_base:
            raise ValueError(f"{bookmaker.id} has no uof_api_base")
        self.bookmaker = bookmaker

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_websocket_odds=bool(self.bookmaker.odds_ws_url),
            has_http_snapshot=True,
            needs_login=self.bookmaker.auth_for_odds == "required",
            notes=self.bookmaker.notes,
        )

    def _headers(self) -> dict[str, str]:
        return {
            "Referer": self.bookmaker.site_url,
            "Accept": "application/json",
        }

    def _get(self, path: str, *, params: dict | None = None, timeout: int = 20) -> dict:
        url = self.bookmaker.uof_api_base.rstrip("/") + path
        r = creq.get(
            url,
            params=params,
            impersonate="chrome",
            timeout=timeout,
            headers=self._headers(),
        )
        if r.status_code != 200:
            raise RuntimeError(f"{self.bookmaker.id} HTTP {r.status_code} {path}")
        data = r.json()
        if isinstance(data, dict) and data.get("bizCode") not in (None, 10000):
            raise RuntimeError(
                f"{self.bookmaker.id} bizCode {data.get('bizCode')}: {data.get('message')}"
            )
        return data

    def list_football_events(self, *, limit: int = 50) -> list[EventRef]:
        # SportyBet-shaped upcoming list; other UOF books often mirror it.
        params = {
            "sportId": "sr:sport:1",
            "marketId": "1,18,10",
            "pageSize": min(limit, 100),
            "pageNum": 1,
            "timeline": 3,
        }
        try:
            data = self._get("/factsCenter/pcUpcomingEvents", params=params)
        except Exception:
            if self.bookmaker.id == BookmakerId.SPORTYBET:
                from Database.Get_data.sportybet_api import upcoming_matches as um

                rows = um.get_upcoming_football_matches(time_filter_hours=3)
                out_sb: list[EventRef] = []
                for r in rows[:limit]:
                    eid = r.get("event_id") or r.get("match_id") or ""
                    out_sb.append(
                        EventRef.from_sr_event_id(
                            str(eid),
                            r.get("home") or r.get("home_team") or "",
                            r.get("away") or r.get("away_team") or "",
                            start_ts_ms=r.get("start_ts_ms") or r.get("estimate_start_time"),
                            league=r.get("league"),
                        )
                    )
                return out_sb
            raise
        out: list[EventRef] = []
        for t in (data.get("data") or {}).get("tournaments") or []:
            league = f"{t.get('categoryName', '')} {t.get('name', '')}".strip()
            for ev in t.get("events") or []:
                out.append(
                    EventRef.from_sr_event_id(
                        ev.get("eventId") or "",
                        ev.get("homeTeamName") or "",
                        ev.get("awayTeamName") or "",
                        start_ts_ms=ev.get("estimateStartTime"),
                        league=league or None,
                    )
                )
                if len(out) >= limit:
                    return out
        return out

    def fetch_event_raw(self, sr_match_id: str, *, live: bool = False) -> dict[str, Any]:
        eid = f"sr:match:{sr_match_id}"
        product = 1 if live else 3
        path = "/factsCenter/event"
        return self._get(path, params={"eventId": eid, "productId": product})

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        now = time.time()
        if self.bookmaker.id == BookmakerId.SPORTYBET:
            from Database.Get_data.sportybet_api import api_data

            if event.is_live:
                # in-play odds (productId=1) — never compare against prematch
                body = api_data.factscenter_event(event.sr_match_id)
            else:
                body = self._sportybet_event_prematch(event.sr_match_id)
                if not (body.get("markets")):
                    body = api_data.factscenter_event(event.sr_match_id)
        else:
            raw = self.fetch_event_raw(event.sr_match_id, live=event.is_live)
            body = raw.get("data") if "data" in raw and "eventId" not in raw else raw
        return boards_from_uof_event(
            body, self.bookmaker.id, fetched_at=now, canonical_event=event,
        )

    @staticmethod
    def _sportybet_event_prematch(match_id: str) -> dict:
        from Database.Get_data.sportybet_api import api_data

        eid = f"sr:match:{match_id}"
        j = api_data._fc_get(
            api_data._session(),
            "/factsCenter/event",
            {"eventId": eid, "productId": 3},
        )
        return j.get("data") or {}

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """alive-ng Socket.IO odds push for any UOF book with an ``odds_ws_url``
        (SportyBet, Bet9ja, BetKing).  Books without one fall back to HTTP."""
        if not self.bookmaker.odds_ws_url:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return
        from Database.Get_data.sportybet_api import odds_socket as sbs

        try:
            if self.bookmaker.id == BookmakerId.SPORTYBET:
                from Database.Get_data.sportybet_api import api_data

                if event.is_live:
                    body = api_data.factscenter_event(event.sr_match_id)
                else:
                    body = self._sportybet_event_prematch(event.sr_match_id)
                    if not body.get("markets"):
                        body = api_data.factscenter_event(event.sr_match_id)
            else:
                raw = self.fetch_event_raw(event.sr_match_id, live=event.is_live)
                body = raw.get("data") if "data" in raw and "eventId" not in raw else raw
            if not body:
                raise ValueError("empty factsCenter event")
        except Exception:
            yield from super().stream_market_boards(event, max_seconds=max_seconds)
            return

        sock = sbs.SportyBetSocket(
            socket_url=self.bookmaker.odds_ws_url,
            origin=self.bookmaker.site_url.rstrip("/"),
            referer=self.bookmaker.site_url.rstrip("/") + "/",
        )
        sock.subscribe_match(body)
        end = time.time() + max_seconds
        state_markets: dict[str, dict] = {}
        for upd in sock.updates(max_seconds=max_seconds):
            if time.time() > end:
                break
            state_markets[upd["market_key"]] = upd
            pseudo_event = {
                "eventId": body.get("eventId"),
                "homeTeamName": body.get("homeTeamName"),
                "awayTeamName": body.get("awayTeamName"),
                "markets": self._markets_from_socket_state(state_markets),
            }
            yield boards_from_uof_event(
                pseudo_event,
                self.bookmaker.id,
                fetched_at=time.time(),
                canonical_event=event,
            )

    @staticmethod
    def _markets_from_socket_state(state: dict[str, dict]) -> list[dict]:
        markets = []
        for mk in state.values():
            outcomes = []
            for o in mk.get("outcomes") or []:
                outcomes.append({
                    "id": o.get("outcome_id"),
                    "desc": o.get("desc"),
                    "odds": o.get("odds"),
                    "isActive": o.get("active", True),
                })
            markets.append({
                "id": mk.get("market_id"),
                "name": mk.get("name"),
                "specifier": mk.get("specifier") or "",
                "outcomes": outcomes,
            })
        return markets