"""BetWay NG SignalR synapse-hub (skipNegotiation WS). Scoreboard/score patches only."""
from __future__ import annotations

import json
import threading
import time
import uuid

try:
    import websocket
except ImportError as e:
    raise ImportError("betway_socket needs websocket-client") from e

from Database.Get_data.sportybet_api import betway_api
from Database.Get_data.sportybet_api import source_breaker as sb

HUB = "wss://feeds-roa2.betwayafrica.com/br/_apis/public-hub/synapse-hub"
HEADERS = [
    "Origin: https://www.betway.com.ng",
    "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
]


def _affinity() -> str:
    return str(uuid.uuid4())


def _send(ws, obj):
    ws.send(json.dumps(obj, separators=(",", ":")) + "\x1e")


class BetwaySocket(threading.Thread):
    """Subscribe to game-state updates for one live soccer event."""

    def __init__(self, match_id: str, on_patch, *, logger=None, stop_event=None):
        super().__init__(daemon=True, name="betway-ws")
        self.match_id = str(match_id)
        self.on_patch = on_patch
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()
        self.err = None
        self._bw_id = None

    def stop(self):
        self.stop_evt.set()

    def _subscribe(self, ws, event_id: int):
        inv = 1
        for target in (
            "SubscribeToGameStateUpdates",
            "SubscribeToBetBookEventUpdates",
            "SubscribeToEventUpdates",
        ):
            _send(ws, {
                "type": 1,
                "invocationId": str(inv),
                "target": target,
                "arguments": [[event_id]],
            })
            inv += 1

    def run(self):
        while not self.stop_evt.is_set():
            if not sb.allow(sb.BETWAY):
                self.stop_evt.wait(5)
                continue
            ev = None
            try:
                ev = betway_api.find_sr_match(self.match_id)
                self._bw_id = betway_api.betway_event_id(ev) if ev else None
            except Exception as e:
                self.log("betway lookup err:", repr(e)[:120])
            if not self._bw_id:
                self.stop_evt.wait(60)
                continue
            ws = None
            try:
                hdr = HEADERS + [f"x-signalr-affinity: {_affinity()}"]
                ws = websocket.create_connection(HUB, timeout=20, header=hdr)
                ws.settimeout(1.0)
                _send(ws, {"protocol": "json", "version": 1})
                handshake_ok = False
                inv_sent = False
                while not self.stop_evt.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8", "replace")
                    if not handshake_ok and "{}" in raw:
                        handshake_ok = True
                    if handshake_ok and not inv_sent:
                        self._subscribe(ws, self._bw_id)
                        inv_sent = True
                        self.log("betway ws subscribed event", self._bw_id)
                    if '{"type":6}' in raw or raw.strip().startswith('{"type":6}'):
                        _send(ws, {"type": 6})
                        continue
                    patch = betway_api.patch_from_signalr_frame(
                        raw, match_id=self.match_id, betway_id=self._bw_id)
                    if patch:
                        patch["at"] = time.time()
                        self.on_patch(patch)
                        sb.success(sb.BETWAY)
            except Exception as e:
                self.err = repr(e)[:200]
                sb.failure(sb.BETWAY, e)
                self.log("betway ws:", self.err)
                self.stop_evt.wait(3)
            finally:
                try:
                    if ws:
                        ws.close()
                except Exception:
                    pass