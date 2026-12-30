"""Probe the 15 books' real-time push protocol via Chrome DevTools (performance log).

For each book: load the football page, wait for websockets to connect, then report
every ``Network.webSocketCreated`` URL (the push endpoint) plus a sample of the
first received frames (to identify the protocol: Socket.IO / SignalR / raw WS / etc).
"""
from __future__ import annotations

import json
import sys
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

BOOKS = [
    ("sportybet", "https://www.sportybet.com/ng/sport/football"),
    ("msport", "https://www.msport.com/ng/sport/football"),
    ("betano", "https://www.betano.ng/sport/football/"),
    ("betking", "https://betking.com/sport/football"),
    ("bet9ja", "https://sports.bet9ja.com/en/sport/football"),
    ("1xbet", "https://1xbet.ng/en/line/football/"),
    ("22bet", "https://22bet.ng/en/line/football/"),
    ("melbet", "https://melbet.ng/en/line/football/"),
    ("betwinner", "https://betwinner.ng/en/line/football/"),
    ("paripesa", "https://paripesa.ng/en/line/football/"),
    ("betway", "https://www.betway.com.ng/sport/soccer"),
    ("fortebet", "https://www.fortebet.ng/"),
    ("nairabet", "https://www.nairabet.com/"),
    ("accessbet", "https://www.accessbet.com/"),
    ("betpawa", "https://betpawa.ng/"),
]

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def probe(name: str, url: str, wait_s: float):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--disable-gpu")
    opts.add_argument(f"--user-agent={UA}")
    opts.add_argument("--window-size=1366,900")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})

    try:
        driver = webdriver.Chrome(options=opts)
    except Exception as e:
        print(f"[{name}] LAUNCH FAIL: {str(e)[:120]}")
        return

    try:
        driver.get(url)
        time.sleep(wait_s)
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"[{name}] NAV/LOG FAIL: {str(e)[:120]}")
        driver.quit()
        return

    ws_urls: dict[str, list[str]] = {}
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        if m.get("method") != "Network.webSocketCreated":
            continue
        u = m["params"]["url"]
        host = urlsplit(u).netloc
        ws_urls.setdefault(host, []).append(u)

    print(f"\n=== {name} ({url}) ===")
    if not ws_urls:
        print("  NO websocket created (REST-only or WS blocked)")
    else:
        for host, urls in ws_urls.items():
            uniq = sorted(set(urls))
            print(f"  {host}  ({len(uniq)} endpoint):")
            for u in uniq[:3]:
                print(f"      {u}")

    driver.quit()


def main():
    only = sys.argv[1:] if len(sys.argv) > 1 else None
    wait_s = 22.0
    for name, url in BOOKS:
        if only and name not in only:
            continue
        t0 = time.time()
        probe(name, url, wait_s)
        print(f"  [took {time.time() - t0:.1f}s]")
        time.sleep(1.0)


if __name__ == "__main__":
    main()
