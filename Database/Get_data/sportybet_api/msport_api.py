"""MSport NG live list (sr:match ids) and status push topic builder."""
from __future__ import annotations

import re
import time

from Database.Get_data.sportybet_api.source_registry import MSPORT_LIVE_URL

_HEADERS = {"Referer": "https://www.msport.com/ng/", "Accept": "application/json"}
_LIST_CACHE = {"at": 0.0, "events": None}
_LIST_TTL = 25.0


def _tail(sr_id: str | None) -> str:
    if not sr_id:
        return ""
    return str(sr_id).split(":")[-1]


def status_topic(event: dict) -> str | None:
    """Build MSport GROUP status topic from a live-list event dict."""
    eid = event.get("eventId")
    if not eid:
        return None
    sport = _tail(event.get("sportId") or "sr:sport:1") or "1"
    cat = _tail(event.get("categoryId"))
    tour = event.get("tournamentId")
    if not cat or not tour:
        return None
    return f"{sport}^{cat}^{tour}^{eid}^status"


def fetch_live_events(*, timeout: int = 18, force: bool = False) -> list:
    now = time.time()
    if not force and _LIST_CACHE["events"] is not None and now - _LIST_CACHE["at"] < _LIST_TTL:
        return _LIST_CACHE["events"]
    from curl_cffi import requests as creq

    r = creq.get(MSPORT_LIVE_URL, impersonate="chrome", timeout=timeout, headers=_HEADERS)
    if r.status_code != 200:
        raise RuntimeError(f"msport live list HTTP {r.status_code}")
    events = ((r.json().get("data") or {}).get("events") or [])
    _LIST_CACHE.update(at=now, events=events)
    return events


def find_sr_match(match_id: str, events=None) -> dict | None:
    want = f"sr:match:{match_id}"
    for e in events if events is not None else fetch_live_events():
        if e.get("eventId") == want:
            return e
    return None


def has_sr_match(match_id: str) -> bool:
    return find_sr_match(str(match_id)) is not None


def parse_score(raw) -> tuple[int, int] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        h, a = raw.get("home"), raw.get("away")
        if h is not None and a is not None:
            return int(h), int(a)
        return None
    s = str(raw).replace(" ", "")
    m = re.match(r"(\d+)[:\-](\d+)", s)
    if m:
        return int(m.group(1)), int(m.group(2))
    return None


def patch_from_ws(payload: dict) -> dict:
    """Normalized live patch from decoded MSport status body."""
    out = {"source": "msport"}
    sc = parse_score(payload.get("eventScore") or payload.get("score"))
    if sc:
        out["score_home"], out["score_away"] = sc
    clk = payload.get("eventPlayedTime") or payload.get("playedSeconds") or payload.get("playedTime")
    if clk not in (None, ""):
        out["clock_raw"] = clk
    phase = payload.get("eventMatchPeriod") or payload.get("matchStatus")
    if phase:
        out["stage"] = _map_stage(str(phase))
    return out


def patch_from_list(event: dict) -> dict:
    out = {"source": "msport"}
    sc = parse_score(event.get("score") or event.get("scoreOfWholeMatch"))
    if sc:
        out["score_home"], out["score_away"] = sc
    clk = event.get("playedTime") or event.get("playedSeconds")
    if clk not in (None, ""):
        out["clock_raw"] = clk
    st = event.get("matchStatus")
    if st:
        out["stage"] = _map_stage(str(st))
    return out


def _map_stage(s: str) -> str:
    low = s.strip().lower()
    if "1st" in low or low in ("h1", "first"):
        return "1st half"
    if "2nd" in low or low in ("h2", "second"):
        return "2nd half"
    if "half" in low and "extra" not in low:
        return "halftime"
    if low in ("ended", "ft", "finished"):
        return "ended"
    return s