"""Directly probe the Line-family (cvio-digi) WS to learn its command protocol."""
from __future__ import annotations

import json
import sys
import time

try:
    import websocket
except ImportError:
    print("websocket-client not installed")
    sys.exit(1)

URL = "wss://siteapi.cvio-digi.com/websocketcreate?brandId=1003"


def probe():
    ws = websocket.create_connection(
        URL, timeout=20,
        header=["Origin: https://melbet.ng/", "User-Agent: Mozilla/5.0"],
    )
    ws.settimeout(3.0)
    print("connected to", URL)

    def send(obj):
        ws.send(json.dumps(obj, separators=(",", ":")))
        print("  SENT:", json.dumps(obj)[:200])

    # 1. Settings (the first command the page sends)
    send({"Command": "Settings", "Data": {"LangCode": "en"}})

    # read whatever the server pushes for a while
    t0 = time.time()
    while time.time() - t0 < 20:
        try:
            raw = ws.recv()
        except websocket.WebSocketTimeoutException:
            continue
        except Exception as e:
            print("  recv err:", e)
            break
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", "replace")
        print("  RECV:", raw[:300])
    ws.close()


if __name__ == "__main__":
    probe()
