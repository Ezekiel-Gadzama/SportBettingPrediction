"""Try multiple factsCenter API bases (page-discovered) per UOF-brand book."""
from __future__ import annotations

import time
from typing import Any

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.markets import boards_from_uof_event
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.feeds.base import FeedCapabilities, OddsFeed
from sportbetting.core.event_resolver import find_in_catalog, verify_response_fixture
from sportbetting.feeds.uof_paths import UOF_CANDIDATES


class MultiUOFOddsFeed(OddsFeed):
    def __init__(self, bookmaker: Bookmaker):
        self.bookmaker = bookmaker
        self._candidates = UOF_CANDIDATES.get(bookmaker.id, [])
        if bookmaker.uof_api_base and not self._candidates:
            self._candidates = [(bookmaker.uof_api_base, bookmaker.odds_ws_url)]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_websocket_odds=bool(self.bookmaker.odds_ws_url),
            has_http_snapshot=bool(self._candidates),
            needs_login=self.bookmaker.auth_for_odds == "required",
            integration="full" if self._candidates else "partial",
            notes=self.bookmaker.notes,
        )

    def _headers(self, referer: str) -> dict[str, str]:
        return {"Referer": referer, "Accept": "application/json"}

    def _fetch_body(self, base: str, sr_match_id: str) -> dict[str, Any] | None:
        eid = f"sr:match:{sr_match_id}"
        referer = self.bookmaker.site_url
        for product in (3, 1):
            url = base.rstrip("/") + "/factsCenter/event"
            try:
                r = creq.get(
                    url,
                    params={"eventId": eid, "productId": product},
                    impersonate="chrome",
                    timeout=22,
                    headers=self._headers(referer),
                )
                if r.status_code != 200:
                    continue
                j = r.json()
                if j.get("bizCode") not in (None, 10000):
                    continue
                data = j.get("data") or {}
                if data.get("markets"):
                    return data
            except Exception:
                continue
        return None

    def _fetch_upcoming_catalog(self, base: str) -> dict[str, Any] | list | None:
        referer = self.bookmaker.site_url
        params = {
            "sportId": "sr:sport:1",
            "marketId": "1,18,10",
            "pageSize": 100,
            "pageNum": 1,
            "timeline": 3,
        }
        try:
            r = creq.get(
                base.rstrip("/") + "/factsCenter/pcUpcomingEvents",
                params=params,
                impersonate="chrome",
                timeout=25,
                headers=self._headers(referer),
            )
            if r.status_code != 200:
                return None
            j = r.json()
            if j.get("bizCode") not in (None, 10000):
                return None
            return j.get("data") or j
        except Exception:
            return None

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        if self.bookmaker.id == BookmakerId.SPORTYBET:
            from sportbetting.feeds.uof_feed import UOFOddsFeed

            return UOFOddsFeed(self.bookmaker).fetch_market_boards(event)

        now = time.time()
        last_err = None
        for base, _ws in self._candidates:
            body = self._fetch_body(base, event.sr_match_id)
            if body:
                home = body.get("homeTeamName") or body.get("home") or ""
                away = body.get("awayTeamName") or body.get("away") or ""
                if home or away:
                    if not verify_response_fixture(event, str(home), str(away)):
                        body = None
                if body:
                    return boards_from_uof_event(
                        body,
                        self.bookmaker.id,
                        fetched_at=now,
                        canonical_event=event,
                    )
            if body is None:
                catalog = self._fetch_upcoming_catalog(base)
                if catalog is not None:
                    hit = find_in_catalog(catalog, event, prefer_sportradar=True)
                    if hit and hit.raw:
                        alt_id = hit.native_event_id
                        tail = alt_id.split(":")[-1] if alt_id else event.sr_match_id
                        retry = self._fetch_body(base, tail)
                        if retry and (retry.get("markets")):
                            return boards_from_uof_event(
                                retry,
                                self.bookmaker.id,
                                fetched_at=now,
                                canonical_event=event,
                            )
            last_err = base
        if last_err:
            raise RuntimeError(
                f"{self.bookmaker.id}: no factsCenter/event (sr or catalog) at {last_err}"
            )
        return []