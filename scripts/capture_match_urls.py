"""Discover the real match-page URL (live + prematch) for each book by clicking into a match."""
from __future__ import annotations

import time

from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# (name, live-page, prematch-page)
SITES = [
    ("sportybet", "https://www.sportybet.com/ng/sport/football/live", "https://www.sportybet.com/ng/sport/football"),
    ("msport", "https://www.msport.com/ng/sport/football/live", "https://www.msport.com/ng/sport/football"),
    ("bet9ja", "https://sports.bet9ja.com/en/live", "https://sports.bet9ja.com/en/sport/football"),
    ("betking", "https://betking.com/", "https://betking.com/"),
    ("betway", "https://www.betway.com.ng/live/soccer", "https://www.betway.com.ng/sport/soccer"),
    ("fortebet", "https://www.fortebet.ng/live", "https://www.fortebet.ng/sport/football"),
    ("betano", "https://www.betano.ng/live/football/", "https://www.betano.ng/sport/football/"),
    ("betpawa", "https://betpawa.ng/", "https://betpawa.ng/"),
    ("nairabet", "https://www.nairabet.com/", "https://www.nairabet.com/"),
    ("accessbet", "https://www.accessbet.com/", "https://www.accessbet.com/"),
    ("1xbet", "https://1xbet.ng/en/live/football/", "https://1xbet.ng/en/line/football/"),
    ("22bet", "https://22bet.ng/en/live/football/", "https://22bet.ng/en/line/football/"),
    ("melbet", "https://melbet.ng/en/live/football/", "https://melbet.ng/en/line/football/"),
    ("betwinner", "https://betwinner.ng/en/live/football/", "https://betwinner.ng/en/line/football/"),
    ("paripesa", "https://paripesa.ng/en/live/football/", "https://paripesa.ng/en/line/football/"),
]

SELECTORS = [
    "a[href*='live']", "a[href*='match']", "a[href*='event']",
    "[class*='event']", "[class*='match']", "a.game-block", "a[class*='event-row']",
    "a[data-testid*='event']", "a.c-events__item",
]


def click_first(driver):
    for sel in SELECTORS:
        try:
            els = driver.find_elements(By.CSS_SELECTOR, sel)
            for e in els:
                if e.is_displayed() and e.is_enabled():
                    e.click()
                    return True
        except Exception:
            continue
    # JS fallback
    try:
        driver.execute_script(
            "var a=document.querySelectorAll('a,div[class*=event],div[class*=match]');"
            "for(var i=0;i<a.length;i++){var t=(a[i].textContent||'');"
            "if(/ v /i.test(t) && a[i].getBoundingClientRect().width>0){a[i].click();return;}}"
        )
        return True
    except Exception:
        return False


def probe(name, live_url, prematch_url):
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(30)
    result = {"name": name}
    try:
        # live
        driver.get(live_url)
        time.sleep(5)
        click_first(driver)
        time.sleep(6)
        result["live_match_url"] = driver.current_url
    except Exception as e:
        result["live_match_url"] = f"ERR {str(e)[:60]}"
    try:
        # prematch
        driver.get(prematch_url)
        time.sleep(5)
        click_first(driver)
        time.sleep(6)
        result["prematch_match_url"] = driver.current_url
    except Exception as e:
        result["prematch_match_url"] = f"ERR {str(e)[:60]}"
    driver.quit()
    print(f"[{name}]", flush=True)
    print(f"    live:     {result['live_match_url']}", flush=True)
    print(f"    prematch: {result['prematch_match_url']}", flush=True)


if __name__ == "__main__":
    import sys
    only = sys.argv[1:] or None
    for name, lv, pm in SITES:
        if only and name not in only:
            continue
        probe(name, lv, pm)
