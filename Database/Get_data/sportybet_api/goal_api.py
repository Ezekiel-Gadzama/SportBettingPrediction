"""Goal.com live-scores HTTP + websocket helpers (events/score; no scraper overwrite)."""
from __future__ import annotations

import json
import re
import time
from difflib import SequenceMatcher
from urllib.request import Request, urlopen

from Database.Get_data.sportybet_api.source_registry import GOAL_EN_NG

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_TOKEN_RE = re.compile(r"authToken=([A-Za-z0-9]+)")
_CHUNK_RE = re.compile(r"/_next/static/chunks/pages/live-scores-[^\"']+\.js")
_TOKEN_CACHE = {"at": 0.0, "token": None}
_TOKEN_TTL = 3600.0
_LIST_CACHE = {"at": 0.0, "matches": None}
_LIST_TTL = 25.0

_WS_BASE = "wss://prod.sdl-socket-service.footballco.cloud/"


def ws_url(*, token: str | None = None) -> str:
    tok = token or fetch_ws_token()
    if not tok:
        raise RuntimeError("goal.com authToken not found")
    return f"{_WS_BASE}?authToken={tok}&appVersion=goal-web-v1"


def _get(url: str, headers: dict | None = None, *, timeout: float = 22) -> bytes:
    req = Request(url, headers=headers or {"User-Agent": UA, "Accept": "*/*"})
    with urlopen(req, timeout=timeout) as r:
        return r.read()


def fetch_ws_token(*, force: bool = False) -> str | None:
    now = time.time()
    if not force and _TOKEN_CACHE["token"] and now - _TOKEN_CACHE["at"] < _TOKEN_TTL:
        return _TOKEN_CACHE["token"]
    html = _get(f"{GOAL_EN_NG}/live-scores", {"User-Agent": UA, "Accept": "text/html"})
    text = html.decode("utf-8", errors="replace")
    m = _CHUNK_RE.search(text)
    token = None
    if m:
        chunk = _get("https://www.goal.com" + m.group(0))
        cm = _TOKEN_RE.search(chunk.decode("utf-8", errors="replace"))
        token = cm.group(1) if cm else None
    _TOKEN_CACHE.update(at=now, token=token)
    return token


def live_matches(*, force: bool = False) -> list:
    now = time.time()
    if not force and _LIST_CACHE["matches"] is not None and now - _LIST_CACHE["at"] < _LIST_TTL:
        return _LIST_CACHE["matches"]
    body = _get(
        "https://www.goal.com/api/live-scores/refresh",
        {"User-Agent": UA, "Accept": "application/json", "Referer": f"{GOAL_EN_NG}/live-scores"},
    )
    j = json.loads(body)
    matches = list(j.get("matches") or [])
    _LIST_CACHE.update(at=now, matches=matches)
    return matches


def _norm(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (name or "").lower())


def find_match(home: str, away: str, matches=None) -> dict | None:
    nh, na = _norm(home), _norm(away)
    if not nh or not na:
        return None
    best, score = None, 0.0
    for m in matches if matches is not None else live_matches():
        ta = _norm(((m.get("teamA") or {}).get("name") or m.get("teamAName") or ""))
        tb = _norm(((m.get("teamB") or {}).get("name") or m.get("teamBName") or ""))
        if not ta or not tb:
            continue
        s = SequenceMatcher(None, nh + na, ta + tb).ratio()
        if (nh in ta or ta in nh) and (na in tb or tb in na):
            s += 0.2
        if s > score:
            score, best = s, m
    return best if score >= 0.55 else None


def match_refresh(goal_id: str, *, edition: str = "en", timeout: float = 18) -> dict:
    url = (
        f"https://www.goal.com/api/match/refresh?edition={edition}"
        f"&id={goal_id}&tab=overview&includeAside=false"
    )
    body = _get(
        url,
        {"User-Agent": UA, "Accept": "application/json", "Referer": f"{GOAL_EN_NG}/live-scores"},
        timeout=timeout,
    )
    return json.loads(body)


_PERIOD = {
    "FIRST_HALF": "1st half",
    "SECOND_HALF": "2nd half",
    "HALF_TIME": "halftime",
    "EXTRA_TIME": "extra time",
    "PENALTIES": "penalties",
}


def patch_from_ws_message(msg: dict) -> dict | None:
    """Normalize MATCH_GOAL / MATCH_PERIOD / MATCH_GOAL_CANCELLED payloads."""
    if not isinstance(msg, dict):
        return None
    typ = msg.get("type") or ""
    if typ not in ("MATCH_GOAL", "MATCH_GOAL_CANCELLED", "MATCH_PERIOD"):
        return None
    data = msg.get("data") or {}
    out = {"source": "goal", "ws_type": typ, "goal_event": typ in (
        "MATCH_GOAL", "MATCH_GOAL_CANCELLED")}
    score = ((data.get("score") or {}).get("total") or {})
    ha, aw = score.get("teamA"), score.get("teamB")
    if ha is not None and aw is not None:
        out["score_home"], out["score_away"] = int(ha), int(aw)
    period = data.get("period") or {}
    ptype = period.get("type")
    if ptype:
        out["stage"] = _PERIOD.get(str(ptype), str(ptype).replace("_", " ").lower())
    minute = period.get("minute")
    extra = period.get("extra") or 0
    if minute is not None:
        try:
            m = int(minute) + int(extra or 0)
            out["clock_raw"] = f"{m}:00"
            out["clock_sec"] = m * 60
        except (TypeError, ValueError):
            pass
    if len(out) <= 2:
        return None
    return out


def patch_from_refresh(blob: dict) -> dict | None:
    """Score/period from match refresh (no scorer lists)."""
    if not isinstance(blob, dict):
        return None
    m = blob.get("match") or blob.get("data") or blob
    if not isinstance(m, dict):
        return None
    out = {"source": "goal"}
    score = m.get("score") or {}
    if isinstance(score, dict):
        ha, aw = score.get("teamA"), score.get("teamB")
        if ha is not None and aw is not None:
            out["score_home"], out["score_away"] = int(ha), int(aw)
    period = m.get("period") or {}
    if isinstance(period, dict) and period.get("type"):
        out["stage"] = _PERIOD.get(str(period["type"]), str(period["type"]))
    if len(out) <= 1:
        return None
    return out