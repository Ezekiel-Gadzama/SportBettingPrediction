"""Navigate from a book's home page, click into football/live + a match, capture WS frames + URL."""
from __future__ import annotations

import json
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# home page URLs (bookmaker.site_url)
SITES = [
    ("melbet", "https://melbet.ng/"),
    ("1xbet", "https://1xbet.ng/"),
    ("accessbet", "https://www.accessbet.com/"),
    ("betano", "https://www.betano.ng/"),
    ("betpawa", "https://www.betpawa.ng/"),
]

NAV_TEXTS = ["live", "in-play", "inplay", "football", "sports", "sport"]


def js_click_text(driver, words):
    words_js = json.dumps(words)
    return driver.execute_script(f"""
        var words = {words_js};
        var els = document.querySelectorAll('a,button,[class*="nav"],li,span,div');
        for (var i=0;i<els.length;i++){
            var t=(els[i].textContent||'').trim().toLowerCase();
            var r=els[i].getBoundingClientRect();
            if (r.width>30 && r.height>8 && words.some(function(w){{return t===w || t.startsWith(w);}})){
                els[i].click(); return t;
            }
        }
        return null;
    """)


def js_click_match(driver):
    return driver.execute_script("""
        var els = document.querySelectorAll('a,[class*="event"],[class*="match"],[class*="game"]');
        for (var i=0;i<els.length;i++){
            var t=(els[i].textContent||'');
            var r=els[i].getBoundingClientRect();
            if (r.width>60 && r.height>12 && (/ v /i.test(t) || / vs /i.test(t))){
                els[i].click(); return t.slice(0,50);
            }
        }
        return null;
    """)


def probe(name, home):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(40)
    try:
        driver.get(home)
        time.sleep(7)
        nav = js_click_text(driver, NAV_TEXTS)
        time.sleep(6)
        match = js_click_match(driver)
        time.sleep(10)
        url = driver.current_url
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"[{name}] FAIL {str(e)[:90]}")
        driver.quit()
        return

    ws = []
    frames = []
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        method = m.get("method")
        if method == "Network.webSocketCreated":
            ws.append(m["params"]["url"])
        elif method in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
            d = "S" if "Sent" in method else "R"
            p = m.get("params", {}).get("response", {}).get("payloadData", "")
            frames.append((d, p[:180].encode("ascii", "replace").decode("ascii")))

    print(f"\n=== {name} (home={home}) ===")
    print(f"  nav={nav}  match={match}")
    print(f"  final_url={url}")
    print(f"  WS hosts: {sorted(set(urlsplit(u).netloc for u in ws)) or 'NONE'}")
    for d, p in frames[:25]:
        print(f"  {d}: {p}")
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, home in SITES:
        if only and name not in only:
            continue
        probe(name, home)
