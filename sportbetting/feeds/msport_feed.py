"""MSport — full market HTTP (match/detail) + optional odds websocket."""
from __future__ import annotations

import time

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.core.markets import boards_from_uof_event
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.feeds.base import FeedCapabilities, OddsFeed
from sportbetting.feeds import msport_client as mc


class MSportOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.MSPORT]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_websocket_odds=True,
            has_http_snapshot=True,
            integration="full",
            notes="match/detail HTTP + wsxx/wsng GROUP odds topic (UOF encoding).",
        )

    def list_football_events(self, *, limit: int = 50) -> list[EventRef]:
        out: list[EventRef] = []
        try:
            for row in mc.list_upcoming_football(limit=limit):
                eid = row.get("eventId") or row.get("id") or ""
                home = row.get("homeTeam") or row.get("home") or ""
                away = row.get("awayTeam") or row.get("away") or ""
                if eid and home and away:
                    out.append(EventRef.from_sr_event_id(str(eid), home, away))
        except Exception:
            pass
        if out:
            return out[:limit]
        from Database.Get_data.sportybet_api import upcoming_matches as um

        for row in um.get_upcoming_football_matches(time_filter_hours=24)[:limit]:
            out.append(
                EventRef.from_sr_event_id(
                    str(row.get("event_id") or row.get("match_id")),
                    row.get("home") or "",
                    row.get("away") or "",
                )
            )
        return out

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        from sportbetting.core.event_resolver import find_in_catalog

        detail = None
        try:
            detail = mc.fetch_match_detail(event.sr_match_id)
        except Exception:
            catalog = mc.list_upcoming_football(limit=120)
            hit = find_in_catalog(catalog, event, prefer_sportradar=True)
            if hit:
                eid = hit.native_event_id.split(":")[-1]
                detail = mc.fetch_match_detail(eid)
        if detail is None:
            raise RuntimeError(f"msport: no match detail for {event.sr_match_id}")
        uof = mc.msport_markets_to_uof_shape(detail)
        return boards_from_uof_event(
            uof, BookmakerId.MSPORT, fetched_at=time.time(), canonical_event=event,
        )

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        detail = mc.fetch_match_detail(event.sr_match_id)
        uof = mc.msport_markets_to_uof_shape(detail)
        from sportbetting.feeds import msport_odds_socket as mos

        state: dict[str, dict] = {}
        for upd in mos.collect_odds_updates(uof, max_seconds=max_seconds, live=False):
            state[upd["market_key"]] = upd
            pseudo = dict(uof)
            pseudo["markets"] = _markets_from_socket(state)
            yield boards_from_uof_event(
                pseudo, BookmakerId.MSPORT, fetched_at=time.time(), canonical_event=event,
            )
        if not state:
            yield self.fetch_market_boards(event)


def _markets_from_socket(state: dict[str, dict]) -> list[dict]:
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