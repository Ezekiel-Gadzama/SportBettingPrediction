"""MSport Socket.IO (EIO4, wsng.msport.com) live status push."""
from __future__ import annotations

import base64
import json
import threading
import time
import uuid

try:
    import websocket
except ImportError as e:
    raise ImportError("msport_socket needs websocket-client") from e

from Database.Get_data.sportybet_api import msport_api
from Database.Get_data.sportybet_api import source_breaker as sb

URL = "wss://wsng.msport.com/socket.io/?EIO=4&transport=websocket"
PRODUCT = 3000
HEADERS = ["Origin: https://www.msport.com", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64)"]


class MSportSocket(threading.Thread):
    """Subscribe to one match status topic; invoke on_patch(dict) on updates."""

    def __init__(self, topic: str, on_patch, *, logger=None, stop_event=None):
        super().__init__(daemon=True, name="msport-ws")
        self.topic = topic
        self.on_patch = on_patch
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()
        self.err = None

    def stop(self):
        self.stop_evt.set()

    def run(self):
        while not self.stop_evt.is_set():
            if not sb.allow(sb.MSPORT):
                self.stop_evt.wait(5)
                continue
            ws = None
            try:
                ws = websocket.create_connection(URL, timeout=15, header=HEADERS)
                ws.settimeout(1.0)
                rid = 1
                registered = False

                def send(typ, obj):
                    nonlocal rid
                    ws.send("42" + json.dumps(
                        ["data", {"type": typ, "data": json.dumps(obj, separators=(",", ":"))}],
                        separators=(",", ":")))

                while not self.stop_evt.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8", "replace")
                    if raw.startswith("0"):
                        ws.send("40")
                        continue
                    if raw == "2":
                        ws.send("3")
                        continue
                    if raw.startswith("40") and not registered:
                        send("reg", {"devType": "WEB", "deviceId": str(uuid.uuid4()),
                                    "requestId": rid, "productCode": PRODUCT})
                        rid += 1
                        continue
                    if not raw.startswith("42"):
                        continue
                    body = json.loads(raw[2:])[1]
                    inner = json.loads(body["data"]) if isinstance(body.get("data"), str) else body
                    if body.get("type") == "resp" and not registered:
                        if str(inner.get("retCode")) in ("SUCCESS", "1", "0"):
                            registered = True
                            send("sub", {"topic": self.topic, "subType": "SUB", "pushType": "GROUP",
                                          "requestId": rid, "productCode": PRODUCT})
                            rid += 1
                        continue
                    decoded = None
                    if isinstance(inner, dict) and inner.get("body"):
                        b = inner.get("body") or ""
                        pad = "=" * ((4 - len(b) % 4) % 4)
                        try:
                            decoded = base64.b64decode(b + pad).decode("utf-8", "replace")
                        except Exception:
                            decoded = b
                    if not decoded:
                        continue
                    try:
                        payload = json.loads(decoded)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(payload, dict):
                        continue
                    patch = msport_api.patch_from_ws(payload)
                    patch["at"] = time.time()
                    self.on_patch(patch)
                    sb.success(sb.MSPORT)
            except Exception as e:
                self.err = repr(e)[:200]
                sb.failure(sb.MSPORT, e)
                self.log("msport ws:", self.err)
                self.stop_evt.wait(3)
            finally:
                try:
                    if ws:
                        ws.close()
                except Exception:
                    pass