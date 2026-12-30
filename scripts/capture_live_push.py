"""Capture live-page WebSocket frames for reachable books to reveal their push protocol."""
from __future__ import annotations

import json
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

LIVE_URLS = [
    ("sportybet", "https://www.sportybet.com/ng/sport/football/live"),
    ("msport", "https://www.msport.com/ng/sport/football/live"),
    ("betpawa", "https://betpawa.ng/"),
    ("accessbet", "https://www.accessbet.com/"),
    ("22bet", "https://22bet.ng/en/live/football/"),
    ("paripesa", "https://paripesa.ng/en/live/football/"),
    ("melbet", "https://melbet.ng/en/live/football/"),
    ("betwinner", "https://betwinner.ng/en/live/football/"),
]


def probe(name, url, wait_s=25, max_frames=50):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    try:
        driver = webdriver.Chrome(options=opts)
        driver.get(url)
        time.sleep(wait_s)
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"[{name}] FAIL: {str(e)[:100]}")
        try:
            driver.quit()
        except Exception:
            pass
        return

    ws_hosts = set()
    frames = []
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        method = m.get("method")
        if method == "Network.webSocketCreated":
            u = m["params"]["url"]
            ws_hosts.add(urlsplit(u).netloc)
        elif method in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
            d = "SENT" if "Sent" in method else "RECV"
            p = m.get("params", {}).get("response", {}).get("payloadData", "")
            p = p.encode("ascii", "replace").decode("ascii")
            frames.append((d, p[:200]))

    print(f"\n=== {name} ({url}) ===")
    print(f"  WS hosts: {sorted(ws_hosts) or 'NONE'}")
    # show a compact digest: the first SENT (subscription) and a few RECV samples
    shown = 0
    for d, p in frames[:max_frames]:
        print(f"  {d}: {p}")
        shown += 1
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, url in LIVE_URLS:
        if only and name not in only:
            continue
        probe(name, url)
