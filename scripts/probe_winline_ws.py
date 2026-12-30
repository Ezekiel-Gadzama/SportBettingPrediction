"""Test Winline data_ng WebSocket via curl_cffi (browser-free) and see first messages."""
from __future__ import annotations

import time

from curl_cffi import requests as creq

H = {"Origin": "https://winline.ru", "Referer": "https://winline.ru/",
     "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"}
url = "wss://wss.winline.ru/data_ng?client=newsite&nb=true"
try:
    ws = creq.WebSocket()
    ws.connect(url, headers=H, impersonate="chrome", timeout=20)
    print("connected")
    t0 = time.time()
    n = 0
    while time.time() - t0 < 12 and n < 5:
        try:
            raw = ws.recv()
        except Exception as e:
            continue
        if isinstance(raw, tuple):
            raw = raw[0]
        if raw is None:
            continue
        n += 1
        print("msg", n, type(raw).__name__, len(raw) if hasattr(raw, "__len__") else "")
        print("   ", str(raw)[:200])
    ws.close()
except Exception as e:
    print("FAIL", type(e).__name__, str(e)[:200])
