"""Headed capture: navigate + click into a match, capture WS frames + API endpoints for hard books."""
from __future__ import annotations

import json
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

SITES = [
    ("betgr8", "https://www.betgr8.com/"),
    ("surebet247", "https://surebet247.com/"),
    ("bcgame", "https://bc.game/sports"),
]


def probe(name, home):
    opts = Options()
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--window-size=1280,900")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(40)
    try:
        driver.get(home)
        time.sleep(8)
        # click first football-ish match / live nav
        driver.execute_script("""
            var words=['football','live','soccer','sports'];
            var els=document.querySelectorAll('a,button,[class*="nav"],span,div');
            for(var i=0;i<els.length;i++){var t=(els[i].textContent||'').trim().toLowerCase();
            var r=els[i].getBoundingClientRect();
            if(r.width>30&&r.height>8&&words.some(function(w){return t===w||t.startsWith(w);})){els[i].click();return;}}
        """)
        time.sleep(5)
        driver.execute_script("""
            var els=document.querySelectorAll('a,[class*="event"],[class*="match"],[class*="game"]');
            for(var i=0;i<els.length;i++){var t=(els[i].textContent||'');
            var r=els[i].getBoundingClientRect();
            if(r.width>60&&r.height>12&&(/ v /i.test(t)||/ vs /i.test(t))){els[i].click();return;}}
        """)
        time.sleep(8)
        url = driver.current_url
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"[{name}] FAIL {str(e)[:90]}")
        driver.quit()
        return

    ws = set()
    api = set()
    frames = []
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        method = m.get("method")
        if method == "Network.webSocketCreated":
            ws.add(m["params"]["url"])
        elif method == "Network.requestWillBeSent":
            u = m["params"]["request"]["url"]
            if any(k in u for k in ("/api/", "odds", "feed", "events", "sport")):
                api.add(u.split("?")[0])
        elif method in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
            d = "S" if "Sent" in method else "R"
            p = m.get("params", {}).get("response", {}).get("payloadData", "")
            frames.append((d, p[:150].encode("ascii", "replace").decode("ascii")))

    print(f"\n=== {name} (final url={url}) ===")
    print(f"  WS: {sorted(ws) or 'NONE'}")
    print(f"  API: {sorted(api)[:8] or 'NONE'}")
    for d, p in frames[:15]:
        print(f"  {d}: {p}")
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, home in SITES:
        if only and name not in only:
            continue
        probe(name, home)
