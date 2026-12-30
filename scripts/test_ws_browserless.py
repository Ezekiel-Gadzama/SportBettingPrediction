"""Test whether the bot (curl_cffi) can connect to each book's WS browser-free."""
from __future__ import annotations

import json
import time

from curl_cffi.requests import WebSocket

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")


def test(name, url, origin):
    try:
        ws = WebSocket()
        ws.connect(url, impersonate="chrome", headers={"Origin": origin, "User-Agent": UA}, timeout=20)
        print(f"[{name}] CONNECTED to {url}")
        if "cvio" in url:
            ws.send_str(json.dumps({"Command": "Settings", "Data": {"LangCode": "en"}}))
        else:
            ws.send_str(json.dumps({"subscribe": {"internalId": "test-1", "object": "primaryfixtures"}}))
        t0 = time.time()
        n = 0
        while time.time() - t0 < 8 and n < 5:
            try:
                msg = ws.recv()
            except Exception:
                break
            if msg is None:
                break
            print(f"    RECV: {str(msg)[:200]}")
            n += 1
        ws.close()
    except Exception as e:
        print(f"[{name}] FAIL: {str(e)[:120]}")


test("accessbet", "wss://accessbet.com/ws/", "https://www.accessbet.com/")
test("cvio-digi (melbet)", "wss://siteapi.cvio-digi.com/websocketcreate?brandId=1003", "https://melbet.ng/")
