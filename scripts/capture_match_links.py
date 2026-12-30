"""Extract real match-link hrefs from each book's football/live page (not guessing)."""
from __future__ import annotations

import time

from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

SITES = [
    ("sportybet", "https://www.sportybet.com/ng/sport/football/live"),
    ("msport", "https://www.msport.com/ng/sport/football"),
    ("bet9ja", "https://sports.bet9ja.com/liveCompetitions"),
    ("betking", "https://betking.com/"),
    ("betway", "https://www.betway.com.ng/live/soccer"),
    ("fortebet", "https://www.fortebet.ng/live/preview"),
    ("betano", "https://www.betano.ng/live/football/"),
    ("betpawa", "https://betpawa.ng/events/live?categoryId=2&marketId=1X2&sorting=competitionPriority_DESC"),
    ("nairabet", "https://www.nairabet.com/"),
    ("accessbet", "https://www.accessbet.com/"),
    ("1xbet", "https://1xbet.ng/en/live/football/"),
    ("22bet", "https://22bet.ng/en/live/football/"),
    ("melbet", "https://melbet.ng/en/live/football/"),
    ("betwinner", "https://betwinner.ng/en/live/football/"),
    ("paripesa", "https://paripesa.ng/en/live/football/"),
]


def probe(name, url):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(30)
    try:
        driver.get(url)
        time.sleep(8)
        hrefs = []
        for a in driver.find_elements(By.TAG_NAME, "a"):
            h = a.get_attribute("href") or ""
            t = (a.text or "").strip()
            if not h:
                continue
            low = h.lower()
            # match-ish links: contain match/event/sr:match/live/football + id, or a long slug
            if any(k in low for k in ("match", "event", "sr:match", "/live/", "game")):
                if t and (" v " in t or " - " in t or "/" in t):
                    hrefs.append((t[:40], h))
            elif t and " v " in t.lower():
                hrefs.append((t[:40], h))
        seen = set()
        uniq = []
        for t, h in hrefs:
            if h not in seen:
                seen.add(h)
                uniq.append((t, h))
        print(f"\n=== {name} ===")
        for t, h in uniq[:4]:
            print(f"    [{t}]")
            print(f"        {h}")
        if not uniq:
            print("    (no match links found)")
    except Exception as e:
        print(f"\n=== {name} === FAIL {str(e)[:80]}")
    driver.quit()


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, url in SITES:
        if only and name not in only:
            continue
        probe(name, url)
