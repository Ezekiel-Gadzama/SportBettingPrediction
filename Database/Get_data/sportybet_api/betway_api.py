"""BetWay NG LiveInPlay (score/clock only; no odds)."""
from __future__ import annotations

import json
import re
import time

from Database.Get_data.sportybet_api.source_registry import BETWAY_LIVEINPLAY_URL

_HEADERS = {
    "Referer": "https://www.betway.com.ng/sport/soccer/live",
    "Origin": "https://www.betway.com.ng",
    "Accept": "application/json",
}
_LIST_CACHE = {"at": 0.0, "events": None}
_LIST_TTL = 30.0


def _http_get(url: str, *, timeout: int = 18):
    from curl_cffi import requests as creq

    r = creq.get(url, impersonate="chrome", timeout=timeout, headers=_HEADERS)
    if r.status_code != 200:
        raise RuntimeError(f"betway LiveInPlay HTTP {r.status_code}")
    return r.json()


def fetch_live_events(*, timeout: int = 18, force: bool = False) -> list:
    now = time.time()
    if not force and _LIST_CACHE["events"] is not None and now - _LIST_CACHE["at"] < _LIST_TTL:
        return _LIST_CACHE["events"]
    data = _http_get(BETWAY_LIVEINPLAY_URL, timeout=timeout)
    events = data.get("events") or data.get("Events") or data.get("items") or []
    if not isinstance(events, list):
        events = []
    _LIST_CACHE.update(at=now, events=events)
    return events


def _sr_blob(ev: dict) -> str:
    return json.dumps(ev, ensure_ascii=False).lower()


def find_sr_match(match_id: str, events=None) -> dict | None:
    mid = str(match_id)
    want = {mid, f"sr:match:{mid}", f"match:{mid}"}
    for ev in events if events is not None else fetch_live_events():
        if not isinstance(ev, dict):
            continue
        blob = _sr_blob(ev)
        if any(w in blob for w in want):
            return ev
    return None


def betway_event_id(ev: dict) -> int | None:
    for k in ("eventId", "id", "Id", "eventID"):
        v = ev.get(k)
        if v is not None:
            try:
                return int(v)
            except (TypeError, ValueError):
                continue
    return None


def parse_score(raw) -> tuple[int, int] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        for h, a in (("home", "away"), ("homeScore", "awayScore"), ("team1", "team2")):
            if raw.get(h) is not None and raw.get(a) is not None:
                return int(raw[h]), int(raw[a])
        for k in ("score", "displayScore", "gameScore", "currentScore"):
            sc = parse_score(raw.get(k))
            if sc:
                return sc
        gst = raw.get("gameStateTimeScore")
        if isinstance(gst, dict):
            return parse_score(gst.get("score") or gst)
    if isinstance(raw, list) and len(raw) >= 2:
        return int(raw[0]), int(raw[1])
    s = str(raw).replace(" ", "")
    m = re.match(r"(\d+)[:\-](\d+)", s)
    if m:
        return int(m.group(1)), int(m.group(2))
    return None


def _stage_from(obj: dict) -> str | None:
    for k in ("period", "matchPeriod", "gameState", "state", "status"):
        v = obj.get(k)
        if v is None:
            continue
        s = str(v).lower()
        if "1" in s and ("half" in s or "period" in s or "1st" in s):
            return "1st half"
        if "2" in s and ("half" in s or "period" in s or "2nd" in s):
            return "2nd half"
        if "ht" in s or "half" in s and "time" in s:
            return "halftime"
        if "end" in s or "finish" in s:
            return "finished"
    gst = obj.get("gameStateTimeScore")
    if isinstance(gst, dict):
        return _stage_from(gst)
    return None


def _clock_from(obj: dict) -> str | None:
    for k in ("matchTime", "time", "clock", "displayTime", "elapsedTime", "gameTime"):
        v = obj.get(k)
        if v not in (None, ""):
            return str(v)
    gst = obj.get("gameStateTimeScore")
    if isinstance(gst, dict):
        return _clock_from(gst)
    return None


def patch_from_ws(payload) -> dict | None:
    """Score/clock patch from a SignalR argument blob (ignores odds/markets)."""
    if not isinstance(payload, dict):
        return None
    out = {"source": "betway"}
    sc = parse_score(payload)
    if not sc:
        gst = payload.get("gameStateTimeScore")
        if isinstance(gst, dict):
            sc = parse_score(gst)
            if not sc:
                sc = parse_score(gst.get("score"))
    if sc:
        out["score_home"], out["score_away"] = sc
    clk = _clock_from(payload)
    if clk:
        out["clock_raw"] = clk
    stg = _stage_from(payload)
    if stg:
        out["stage"] = stg
    if out.keys() <= {"source"}:
        return None
    return out


def patch_from_signalr_frame(text: str, *, match_id: str, betway_id: int | None) -> dict | None:
    """Parse one SignalR JSON frame; return a patch when it matches our match."""
    mid = str(match_id)
    want_id = str(betway_id) if betway_id is not None else None
    for part in text.split("\x1e"):
        part = part.strip()
        if not part or part == "{}":
            continue
        try:
            msg = json.loads(part)
        except json.JSONDecodeError:
            continue
        target = (msg.get("target") or "").lower()
        if msg.get("type") == 1 and target and "price" in target:
            continue
        if msg.get("type") == 1 and target and "outcome" in target:
            continue
        if msg.get("type") == 1 and target and "market" in target and "score" not in target:
            continue
        args = msg.get("arguments") or []
        for arg in args:
            if isinstance(arg, dict):
                blob = json.dumps(arg).lower()
                if want_id and want_id not in blob and mid not in blob:
                    if f"sr:match:{mid}" not in blob:
                        continue
                p = patch_from_ws(arg)
                if p:
                    return p
            elif isinstance(arg, list):
                for el in arg:
                    if isinstance(el, dict):
                        p = patch_from_ws(el)
                        if p:
                            return p
    return None