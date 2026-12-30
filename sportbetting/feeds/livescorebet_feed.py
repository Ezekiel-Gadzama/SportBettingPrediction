"""LivescoreBet NG — sportsbook gateway (from page bundle)."""
from __future__ import annotations

import time

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.core.markets import boards_from_uof_event
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.core.event_resolver import find_in_catalog
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

GW = "https://gateway-ng.livescorebet.com/sportsbook/gateway/v1"


class LivescoreBetOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.LIVESCOREBET]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            integration="partial",
            notes="gateway-ng sportsbook API",
        )

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        headers = {
            "Referer": "https://www.livescorebet.com/ng/",
            "Accept": "application/json",
        }
        now = time.time()
        native_ids = [event.sr_match_id, f"sr:match:{event.sr_match_id}"]
        try:
            r = creq.get(
                GW + "/events",
                params={"sport": "football", "limit": 80},
                impersonate="chrome",
                timeout=25,
                headers=headers,
            )
            if r.status_code == 200:
                hit = find_in_catalog(r.json(), event, prefer_sportradar=True)
                if hit:
                    native_ids.insert(0, str(hit.native_event_id).split(":")[-1])
        except Exception:
            pass

        for eid in native_ids:
            for path in (f"/events/{eid}/markets", f"/event/{eid}", f"/events/{eid}"):
                try:
                    r = creq.get(GW + path, impersonate="chrome", timeout=25, headers=headers)
                    if r.status_code != 200:
                        continue
                    data = r.json()
                    body = data.get("data") or data
                    if isinstance(body, dict) and (body.get("markets") or body.get("marketList")):
                        mk = body.get("markets") or body.get("marketList")
                        body = {
                            **body,
                            "markets": mk,
                            "eventId": f"sr:match:{event.sr_match_id}",
                            "homeTeamName": event.home,
                            "awayTeamName": event.away,
                        }
                        return boards_from_uof_event(
                            body,
                            BookmakerId.LIVESCOREBET,
                            fetched_at=now,
                            canonical_event=event,
                        )
                except Exception:
                    continue
        raise RuntimeError(f"livescorebet: gateway unavailable for {event.home} v {event.away}")