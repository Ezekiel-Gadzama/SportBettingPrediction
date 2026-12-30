"""Click into the first live match on each book and capture the odds WebSocket."""
from __future__ import annotations

import json
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

LIVE_URLS = [
    ("1xbet", "https://1xbet.ng/en/live/football/"),
    ("22bet", "https://22bet.ng/en/live/football/"),
    ("melbet", "https://melbet.ng/en/live/football/"),
    ("betwinner", "https://betwinner.ng/en/live/football/"),
    ("paripesa", "https://paripesa.ng/en/live/football/"),
    ("betano", "https://www.betano.ng/sport/football/"),
    ("nairabet", "https://www.nairabet.com/"),
    ("betpawa", "https://betpawa.ng/"),
    ("accessbet", "https://www.accessbet.com/"),
]

CLICK_SELECTORS = [
    "a[href*='live']", "a[href*='match']", "a[href*='event']",
    "[class*='event']", "[class*='match']", "[data-testid*='event']",
    "a.game-block", "a.c-events__item", "a[class*='event-row']",
]


def probe(name, url, wait_after_click=18):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    try:
        driver = webdriver.Chrome(options=opts)
        driver.get(url)
        time.sleep(6)
        # click the first match-like element
        clicked = False
        for sel in CLICK_SELECTORS:
            try:
                els = driver.find_elements(By.CSS_SELECTOR, sel)
                if els:
                    els[0].click()
                    clicked = True
                    break
            except Exception:
                continue
        if not clicked:
            # JS fallback: click first element whose text looks like 'v'
            driver.execute_script(
                "var a=document.querySelectorAll('a,div[class*=event],div[class*=match]');"
                "for(var i=0;i<a.length;i++){var t=(a[i].textContent||'');"
                "if(/ v /i.test(t) && a[i].getBoundingClientRect().width>0){a[i].click();break;}}"
            )
        time.sleep(wait_after_click)
        logs = driver.get_log("performance")
    except Exception as e:
        print(f"[{name}] FAIL: {str(e)[:110]}")
        try:
            driver.quit()
        except Exception:
            pass
        return

    ws = []
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        if m.get("method") == "Network.webSocketCreated":
            ws.append(m["params"]["url"])

    print(f"[{name}] WS ({len(ws)}):")
    for u in sorted(set(ws)):
        print(f"    {u}")
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, url in LIVE_URLS:
        if only and name not in only:
            continue
        probe(name, url)
