"""Headed-browser capture: click a live match and read its real URL."""
from __future__ import annotations

import time

from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

SITES = [
    ("sportybet", "https://www.sportybet.com/ng/sport/football/live"),
    ("msport", "https://www.msport.com/ng/sport/football/live"),
    ("bet9ja", "https://sports.bet9ja.com/liveCompetitions"),
    ("betking", "https://betking.com/"),
    ("betway", "https://www.betway.com.ng/live/soccer"),
    ("fortebet", "https://www.fortebet.ng/live/preview"),
    ("betano", "https://www.betano.ng/live/football/"),
    ("nairabet", "https://www.nairabet.com/"),
    ("accessbet", "https://www.accessbet.com/"),
]


def probe(name, url):
    opts = Options()
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--window-size=1280,900")
    opts.add_argument(f"--user-agent={UA}")
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(40)
    try:
        driver.get(url)
        time.sleep(8)
        # click first match via JS (robust across SPAs)
        clicked = driver.execute_script("""
            var els = document.querySelectorAll('a,[class*="event"],[class*="match"],[data-testid*="event"]');
            for (var i=0;i<els.length;i++){
                var e=els[i]; var t=(e.textContent||'');
                if (/ v /i.test(t) || / vs /i.test(t) || / - /i.test(t)){
                    var r=e.getBoundingClientRect();
                    if (r.width>40 && r.height>10){ e.click(); return t.slice(0,60); }
                }
            }
            return null;
        """)
        time.sleep(7)
        print(f"[{name}]")
        print(f"    clicked: {clicked}")
        print(f"    url:     {driver.current_url}")
    except Exception as e:
        print(f"[{name}] FAIL {str(e)[:80]}")
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, url in SITES:
        if only and name not in only:
            continue
        probe(name, url)
