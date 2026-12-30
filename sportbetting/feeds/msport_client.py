"""MSport NG HTTP client — from page bundle paths (facts-center/query/frontend)."""
from __future__ import annotations

import time
from typing import Any

from curl_cffi import requests as creq

BASE = "https://www.msport.com/api/ng/facts-center/query/frontend"
_HEADERS = {
    "Referer": "https://www.msport.com/ng/",
    "Accept": "application/json",
    "operId": "2",
    "platform": "web",
}


def _get(path: str, *, params: dict | None = None, timeout: int = 30) -> dict:
    url = f"{BASE}/{path.lstrip('/')}"
    r = creq.get(url, params=params, impersonate="chrome", timeout=timeout, headers=_HEADERS)
    if r.status_code != 200:
        raise RuntimeError(f"msport HTTP {r.status_code} {path}")
    j = r.json()
    if j.get("bizCode") not in (10000, None):
        raise RuntimeError(f"msport bizCode {j.get('bizCode')}: {j.get('message')}")
    return j


_LIST_CACHE: dict[str, Any] = {"at": 0.0, "events": None}


def list_upcoming_football(*, limit: int = 50, force: bool = False) -> list[dict]:
    """Events with default 1x2 from home-page list when operId header works."""
    now = time.time()
    if not force and _LIST_CACHE["events"] and now - _LIST_CACHE["at"] < 60:
        return (_LIST_CACHE["events"] or [])[:limit]
    try:
        j = _get("sports-matches-list/home-page", params={"sportId": "sr:sport:1"})
        events = j.get("data") or []
        if isinstance(events, dict):
            events = events.get("events") or events.get("matchList") or []
    except Exception:
        j = _get("focus-matches/v3", params={"sportId": "sr:sport:1"})
        events = j.get("data") or []
        if isinstance(events, dict):
            events = events.get("events") or events.get("matches") or []
    if not isinstance(events, list):
        events = []
    _LIST_CACHE.update(at=now, events=events)
    return events[:limit]


def fetch_match_detail(event_id: str) -> dict:
    """Full markets — same as match page `match/detail?eventId=` (495+ markets observed)."""
    eid = event_id if str(event_id).startswith("sr:") else f"sr:match:{event_id}"
    j = _get("match/detail", params={"eventId": eid})
    data = j.get("data") or {}
    if not data:
        raise RuntimeError(f"msport empty match detail for {eid}")
    return data


def msport_markets_to_uof_shape(detail: dict) -> dict:
    """Convert MSport detail payload to factsCenter-like event for boards_from_uof_event."""
    markets = []
    for m in detail.get("markets") or []:
        spec = m.get("specifiers") or m.get("specifier") or ""
        outs = []
        for o in m.get("outcomes") or []:
            outs.append({
                "id": o.get("id"),
                "desc": o.get("description") or o.get("name") or "",
                "odds": o.get("odds"),
                "isActive": bool(o.get("isActive", 1)),
            })
        markets.append({
            "id": str(m.get("id")),
            "name": m.get("name") or m.get("title") or "",
            "specifier": spec if spec else "",
            "outcomes": outs,
        })
    return {
        "eventId": detail.get("eventId"),
        "homeTeamName": detail.get("homeTeam"),
        "awayTeamName": detail.get("awayTeam"),
        "estimateStartTime": detail.get("startTime"),
        "markets": markets,
    }