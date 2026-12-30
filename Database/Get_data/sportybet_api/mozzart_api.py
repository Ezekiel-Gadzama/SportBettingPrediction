"""MozzartBet NG live snapshot (Socket.IO grouped feed) for match gate."""
from __future__ import annotations

import json
import re
import time

_SNAPSHOT_CACHE = {"at": 0.0, "by_id": None}
_SNAPSHOT_TTL = 30.0


def snapshot_football(*, timeout: float = 12.0) -> dict:
    """Return {betradar_id: event_dict} from one liveroom snapshot."""
    now = time.time()
    if _SNAPSHOT_CACHE["by_id"] is not None and now - _SNAPSHOT_CACHE["at"] < _SNAPSHOT_TTL:
        return _SNAPSHOT_CACHE["by_id"]
    try:
        import websocket
    except ImportError as e:
        raise ImportError("mozzart_api needs websocket-client") from e

    url = "wss://www.mozzartbet.ng/socket.io/?EIO=3&transport=websocket"
    ws = websocket.create_connection(
        url, timeout=15, header=["Origin: https://www.mozzartbet.ng", "User-Agent: Mozilla/5.0"],
    )
    ws.settimeout(2.0)
    end = time.time() + timeout
    grouped = {}
    step = 0
    try:
        while time.time() < end:
            try:
                raw = ws.recv()
            except Exception:
                continue
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8", "replace")
            if raw == "40" and step == 0:
                ws.send("42" + json.dumps(["activateLive", {"room": "liveroom_en", "lang": "en"}],
                                          separators=(",", ":")))
                ws.send("42" + json.dumps(["subLiveSport", 1, "WEB_MAIN", "en"], separators=(",", ":")))
                step = 1
                continue
            if raw == "2":
                ws.send("3")
                continue
            if not raw.startswith("42"):
                continue
            try:
                arr = json.loads(raw[2:])
            except json.JSONDecodeError:
                continue
            payload = arr[1] if len(arr) > 1 else {}
            if isinstance(payload, dict):
                data = payload.get("data")
                if isinstance(data, dict):
                    grouped = data.get("grouped") or {}
                if grouped:
                    break
    finally:
        try:
            ws.close()
        except Exception:
            pass
    _SNAPSHOT_CACHE.update(at=now, by_id=grouped)
    return grouped


def has_betradar_match(match_id: str) -> bool:
    return find_betradar_match(str(match_id)) is not None


def find_betradar_match(match_id: str) -> dict | None:
    mid = str(match_id)
    grouped = snapshot_football()
    for k, m in grouped.items():
        if str(k) == mid and isinstance(m, dict):
            return m
    want = f"sr:match:{mid}"
    for m in grouped.values():
        if not isinstance(m, dict):
            continue
        for fld in ("betradarId", "brMatchId", "matchId", "id"):
            if str(m.get(fld) or "") == mid or str(m.get(fld) or "") == want:
                return m
    return None


def parse_score(raw) -> tuple[int, int] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        s = raw.get("score")
        if s:
            return parse_score(s)
        h, a = raw.get("home"), raw.get("away")
        if h is not None and a is not None:
            return int(h), int(a)
    if isinstance(raw, list) and len(raw) >= 2:
        return int(raw[0]), int(raw[1])
    s = str(raw).replace(" ", "")
    m = re.match(r"(\d+)[:\-](\d+)", s)
    if m:
        return int(m.group(1)), int(m.group(2))
    return None


def patch_from_ws(match: dict) -> dict:
    if not isinstance(match, dict):
        return {"source": "mozzart"}
    out = {"source": "mozzart"}
    sc = match.get("score")
    stats = match.get("statistics") if isinstance(match.get("statistics"), dict) else {}
    if isinstance(sc, dict):
        score = parse_score(sc.get("score"))
        clock = sc.get("matchTimeExtended") or sc.get("matchTime") or match.get("matchTime")
    elif isinstance(sc, list):
        score = parse_score(sc)
        clock = match.get("matchTime")
    else:
        score = parse_score(sc)
        clock = match.get("matchTime")
    if score:
        out["score_home"], out["score_away"] = score
    if clock not in (None, ""):
        out["clock_raw"] = clock
    if match.get("eventStatus"):
        out["stage"] = str(match.get("eventStatus"))
    return out