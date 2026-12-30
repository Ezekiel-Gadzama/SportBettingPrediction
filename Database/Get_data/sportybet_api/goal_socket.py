"""Goal.com SDL websocket — MATCH_GOAL / MATCH_PERIOD only."""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone

try:
    import websocket
except ImportError as e:
    raise ImportError("goal_socket needs websocket-client") from e

from Database.Get_data.sportybet_api import goal_api
from Database.Get_data.sportybet_api import source_breaker as sb

HEADERS = [
    "Origin: https://www.goal.com",
    "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
]


class GoalSocket(threading.Thread):
    def __init__(self, goal_match_id: str, on_patch, *, logger=None, stop_event=None):
        super().__init__(daemon=True, name="goal-ws")
        self.goal_id = str(goal_match_id)
        self.on_patch = on_patch
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()
        self.err = None

    def stop(self):
        self.stop_evt.set()

    def _join(self, ws):
        since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        for ch in ("LIVESCORE", f"MATCH:{self.goal_id}"):
            ws.send(json.dumps({"action": "JoinChannel", "channel": ch}))
            ws.send(json.dumps({"action": "SyncChannel", "channel": ch, "sinceDate": since}))

    def run(self):
        while not self.stop_evt.is_set():
            if not sb.allow(sb.GOAL):
                self.stop_evt.wait(5)
                continue
            ws = None
            try:
                url = goal_api.ws_url()
                ws = websocket.create_connection(url, timeout=18, header=HEADERS)
                ws.settimeout(1.0)
                self._join(ws)
                self.log("goal ws joined", self.goal_id)
                while not self.stop_evt.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    text = raw if isinstance(raw, str) else raw.decode("utf-8", "replace")
                    if self.goal_id not in text:
                        continue
                    try:
                        msg = json.loads(text)
                    except json.JSONDecodeError:
                        continue
                    patch = goal_api.patch_from_ws_message(msg)
                    if patch:
                        patch["at"] = time.time()
                        self.on_patch(patch)
                        sb.success(sb.GOAL)
            except Exception as e:
                self.err = repr(e)[:200]
                sb.failure(sb.GOAL, e)
                self.log("goal ws:", self.err)
                self.stop_evt.wait(3)
            finally:
                try:
                    if ws:
                        ws.close()
                except Exception:
                    pass