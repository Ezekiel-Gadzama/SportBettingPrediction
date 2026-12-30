"""MozzartBet NG Socket.IO (EIO3) live football push."""
from __future__ import annotations

import json
import threading
import time

try:
    import websocket
except ImportError as e:
    raise ImportError("mozzart_socket needs websocket-client") from e

from Database.Get_data.sportybet_api import mozzart_api
from Database.Get_data.sportybet_api import source_breaker as sb

URL = "wss://www.mozzartbet.ng/socket.io/?EIO=3&transport=websocket"
HEADERS = ["Origin: https://www.mozzartbet.ng", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64)"]


class MozzartSocket(threading.Thread):
    """Live sport 1 feed; filters updates for betradar/sr match id."""

    def __init__(self, match_id: str, on_patch, *, logger=None, stop_event=None):
        super().__init__(daemon=True, name="mozzart-ws")
        self.match_id = str(match_id)
        self.on_patch = on_patch
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()
        self.err = None

    def stop(self):
        self.stop_evt.set()

    def _emit_if_match(self, mid, m):
        if not isinstance(m, dict):
            return
        if str(mid) != self.match_id:
            blob = json.dumps(m).lower()
            if self.match_id not in blob and f"sr:match:{self.match_id}" not in blob:
                return
        patch = mozzart_api.patch_from_ws(m)
        patch["at"] = time.time()
        self.on_patch(patch)

    def run(self):
        while not self.stop_evt.is_set():
            if not sb.allow(sb.MOZZART):
                self.stop_evt.wait(5)
                continue
            ws = None
            try:
                ws = websocket.create_connection(URL, timeout=15, header=HEADERS)
                ws.settimeout(1.0)
                step = 0
                last_ping = time.time()
                while not self.stop_evt.is_set():
                    if time.time() - last_ping > 10:
                        ws.send("2")
                        last_ping = time.time()
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8", "replace")
                    if raw == "40" and step == 0:
                        ws.send("42" + json.dumps(
                            ["activateLive", {"room": "liveroom_en", "lang": "en"}], separators=(",", ":")))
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
                    grouped = {}
                    if isinstance(payload, dict):
                        data = payload.get("data")
                        if isinstance(data, dict):
                            grouped = data.get("grouped") or {}
                        if not grouped and payload.get("id"):
                            grouped = {str(payload.get("id")): payload}
                    elif isinstance(payload, list):
                        for el in payload:
                            if isinstance(el, dict) and el.get("grouped"):
                                grouped.update(el.get("grouped") or {})
                    for mid, m in (grouped.items() if isinstance(grouped, dict) else []):
                        if isinstance(m, list):
                            for el in m:
                                self._emit_if_match(mid, el)
                        else:
                            self._emit_if_match(mid, m)
                    sb.success(sb.MOZZART)
            except Exception as e:
                self.err = repr(e)[:200]
                sb.failure(sb.MOZZART, e)
                self.log("mozzart ws:", self.err)
                self.stop_evt.wait(3)
            finally:
                try:
                    if ws:
                        ws.close()
                except Exception:
                    pass