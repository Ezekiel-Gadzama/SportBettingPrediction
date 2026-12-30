"""Test BetGr8 Socket.IO via curl_cffi WebSocket browser-free + GROUPMKT subscribe."""
from __future__ import annotations

import json
import time

from curl_cffi import requests as creq

URL = "wss://ng.v3.push.betgr8.com/socket.io/?EIO=4&transport=websocket"
H = {"Origin": "https://betgr8.com", "Referer": "https://betgr8.com/ng/",
     "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"}

ws = creq.WebSocket()
ws.connect(URL, headers=H, impersonate="chrome", timeout=20)
print("connected")


def recv_until(seconds: float):
    out = []
    t0 = time.time()
    while time.time() - t0 < seconds:
        try:
            raw = ws.recv()
        except Exception as e:
            continue
        if isinstance(raw, tuple):
            raw = raw[0]
        if raw is None:
            continue
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", "replace")
        out.append(raw)
        # stop early once we have a data message
        if len(out) > 6:
            break
    return out


msgs = recv_until(3)
print("initial:", [str(m)[:120] for m in msgs][:3])

ws.send_str("40")
msgs = recv_until(1.5)
print("after 40:", [str(m)[:160] for m in msgs][:2])

ws.send_str('42["SPORT","30:en"]')
msgs = recv_until(2.5)
print("after SPORT:", len(msgs), [str(m)[:160] for m in msgs][:2])

ws.send_str('42["GROUPMKT","1:30:en:1"]')
msgs = recv_until(8)
print("after GROUPMKT: messages", len(msgs))
for i, m in enumerate(msgs[:6]):
    print(f"   [{i}] len={len(m)} head={str(m)[:200]}")

with open("logs/betgr8_grouplmkt_sample.txt", "w", encoding="utf-8") as f:
    for m in msgs:
        f.write(str(m)[:50000] + "\n\n")
print("saved logs/betgr8_grouplmkt_sample.txt", sum(len(m) for m in msgs))
ws.close()
