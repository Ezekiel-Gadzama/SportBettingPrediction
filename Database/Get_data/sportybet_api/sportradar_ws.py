"""Sportradar widget websocket (ws.fn.sportradar.com) — score / clock push lane."""
from __future__ import annotations

import gzip
import json
import struct
import threading
import time

try:
    import websocket
except ImportError as e:
    raise ImportError("sportradar_ws needs websocket-client") from e

from Database.Get_data.sportybet_api import source_breaker as sb

WSS_URL = "wss://ws.fn.sportradar.com/wss"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")


def _frame(obj):
    b = json.dumps(obj, separators=(",", ":")).encode()
    return struct.pack(">BH", 1, len(b)) + b


def _parse(raw):
    if isinstance(raw, str):
        return {"type": "TEXT"}, raw
    _v, n = struct.unpack(">BH", raw[:3])
    h = json.loads(raw[3:3 + n]) if n else {}
    p = raw[3 + n:]
    if p and h.get("compression") == "gzip":
        p = gzip.decompress(p)
    if p and h.get("contentType") in (None, "json"):
        p = json.loads(p)
    elif isinstance(p, bytes):
        p = p.decode("utf-8", "replace")
    return h, p


class SportradarStream:
    def __init__(self, match_id: str, token: str):
        self.match_id = str(match_id)
        self.token = token
        self.topics = {
            f"match_timeline_fn.events.{self.match_id}": -10,
            f"match_timeline_fn.delta.{self.match_id}": -10,
        }
        self.last = {}
        self.ws = None

    def connect(self):
        self.ws = websocket.create_connection(
            f"{WSS_URL}?T={self.token}", timeout=15,
            origin="https://www.sportybet.com", header=[f"User-Agent: {UA}"],
        )
        self.ws.send_binary(_frame({"type": "sub", "subjects": dict(self.topics)}))
        self.ws.settimeout(1.0)
        self.sent = time.time()

    def recv(self):
        if time.time() - self.sent > 20:
            self.ws.send_binary(_frame({"type": "ka"}))
            self.sent = time.time()
        try:
            raw = self.ws.recv()
        except websocket.WebSocketTimeoutException:
            return None
        if raw in ("", b""):
            raise ConnectionError("sportradar ws closed")
        h, p = _parse(raw)
        if h.get("type") == "data":
            self.last[h.get("subject")] = h.get("seq")
        elif h.get("type") == "sub_err" and h.get("subject") in self.last:
            self.last.pop(h["subject"], None)
            self.ws.send_binary(_frame({"type": "sub", "subjects": {h["subject"]: -10}}))
            self.sent = time.time()
        return h, p


def patch_from_payload(p) -> dict:
    """Best-effort score / clock / phase from a WS data payload."""
    out = {"source": "sportradar_ws"}
    blocks = p.get("data") if isinstance(p, dict) and isinstance(p.get("data"), list) else [p]
    mm = {}
    for block in blocks:
        data = (block.get("data") if isinstance(block, dict) else None) or block
        if isinstance(data, dict) and isinstance(data.get("match"), dict):
            mm = data["match"]
            break
        if isinstance(data, dict) and data.get("result"):
            mm = data
            break
    if not mm and isinstance(p, dict) and p.get("match"):
        mm = p["match"]
    res = mm.get("result") or {}
    try:
        if res.get("home") is not None and res.get("away") is not None:
            out["score_home"] = int(res["home"])
            out["score_away"] = int(res["away"])
    except (TypeError, ValueError):
        pass
    ti = mm.get("timeinfo") or {}
    played = ti.get("played")
    if played not in (None, ""):
        try:
            sec = int(float(played))
            out["clock_sec"] = sec
        except (TypeError, ValueError):
            pass
    st = mm.get("status") or {}
    name = (st.get("name") or "").strip()
    if name:
        out["stage"] = name.lower() if name.lower() in (
            "1st half", "halftime", "2nd half", "ended", "finished") else name
    if ti.get("running"):
        out["is_live"] = True
    return out


class SportradarWsLane(threading.Thread):
    def __init__(self, match_id: str, token_fn, on_patch, *, logger=None, stop_event=None):
        super().__init__(daemon=True, name="sportradar-ws")
        self.match_id = str(match_id)
        self.token_fn = token_fn
        self.on_patch = on_patch
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()

    def stop(self):
        self.stop_evt.set()

    def run(self):
        stream = None
        while not self.stop_evt.is_set():
            if not sb.allow(sb.SPORTRADAR_WS):
                self.stop_evt.wait(5)
                continue
            try:
                tok = self.token_fn()
                if not tok:
                    self.stop_evt.wait(5)
                    continue
                stream = SportradarStream(self.match_id, tok)
                stream.connect()
                while not self.stop_evt.is_set():
                    try:
                        r = stream.recv()
                    except Exception as e:
                        sb.failure(sb.SPORTRADAR_WS, e)
                        break
                    if not r:
                        continue
                    _h, p = r
                    if not isinstance(p, dict):
                        continue
                    patch = patch_from_payload(p)
                    if len(patch) > 1:
                        patch["at"] = time.time()
                        self.on_patch(patch)
                        sb.success(sb.SPORTRADAR_WS)
            except Exception as e:
                sb.failure(sb.SPORTRADAR_WS, e)
                self.log("sportradar ws:", repr(e)[:160])
                self.stop_evt.wait(3)
            finally:
                stream = None