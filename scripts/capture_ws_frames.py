"""Capture WebSocket frames for one book to understand its push protocol."""
from __future__ import annotations

import json
import sys
import time

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def capture(name, url, wait_s=25, max_frames=40):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    driver = webdriver.Chrome(options=opts)
    try:
        driver.get(url)
        time.sleep(wait_s)
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"NAV FAIL: {str(e)[:150]}")
        driver.quit()
        return

    frames = []
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        method = m.get("method")
        if method not in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived",
                          "Network.webSocketCreated"):
            continue
        params = m.get("params", {})
        if method == "Network.webSocketCreated":
            frames.append(("WS-OPEN", params.get("url", "")))
        else:
            direction = "SENT" if "Sent" in method else "RECV"
            payload = params.get("response", {}).get("payloadData", "")
            frames.append((direction, payload[:300]))

    print(f"=== {name} ({url}) — {len(frames)} WS events ===")
    for d, p in frames[:max_frames]:
        p = p.encode("ascii", "replace").decode("ascii")
        print(f"  {d}: {p}")
    driver.quit()


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("usage: capture_ws_frames.py <name> <url> [wait_s]")
        sys.exit(1)
    name = sys.argv[1]
    url = sys.argv[2]
    wait = float(sys.argv[3]) if len(sys.argv) > 3 else 25.0
    capture(name, url, wait)
