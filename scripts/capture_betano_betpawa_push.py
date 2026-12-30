"""Capture the push channel (WS + SSE + poll) for Betano and BetPawa on a live match."""
from __future__ import annotations

import json
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

SITES = [
    ("betano", "https://www.betano.ng/live/football/"),
    ("betpawa", "https://betpawa.ng/events/live?categoryId=2&marketId=1X2&sorting=competitionPriority_DESC"),
]


def probe(name, url):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(40)
    try:
        driver.get(url)
        time.sleep(7)
        driver.execute_script("""
            var els=document.querySelectorAll('a,[class*="event"],[class*="match"]');
            for(var i=0;i<els.length;i++){var t=(els[i].textContent||'');
            var r=els[i].getBoundingClientRect();
            if(r.width>60&&r.height>12&&(/ v /i.test(t)||/ vs /i.test(t))){els[i].click();return;}}
        """)
        time.sleep(10)
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"[{name}] FAIL {str(e)[:90]}")
        driver.quit()
        return

    ws = set()
    sse = set()
    poll = {}
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        method = m.get("method")
        params = m.get("params", {})
        if method == "Network.webSocketCreated":
            ws.add(params["url"])
        elif method == "Network.requestWillBeSent":
            req = params.get("request", {})
            u = req.get("url", "")
            rtype = params.get("type", "")
            # EventSource / SSE
            if rtype in ("EventSource",) or "event-stream" in str(req.get("headers", {})):
                sse.add(u)
            # API calls that could carry odds
            if any(k in u for k in ("/api/", "odds", "market", "event", "sport", "feed", "live")):
                poll[u.split("?")[0]] = poll.get(u.split("?")[0], 0) + 1

    print(f"\n=== {name} ===")
    print(f"  WS:  {sorted(ws) or 'NONE'}")
    print(f"  SSE: {sorted(sse) or 'NONE'}")
    print(f"  API/poll (top):")
    for u, n in sorted(poll.items(), key=lambda x: -x[1])[:8]:
        print(f"      x{n}  {u}")
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, url in SITES:
        if only and name not in only:
            continue
        probe(name, url)
