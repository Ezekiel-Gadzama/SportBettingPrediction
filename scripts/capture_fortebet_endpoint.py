"""Open a ForteBet match and capture the API calls it makes (to find full-markets endpoint)."""
from __future__ import annotations

import json
import time

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def probe():
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"--user-agent={UA}")
    opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(40)
    try:
        driver.get("https://www.fortebet.ng/")
        time.sleep(6)
        # click first football match
        driver.execute_script("""
            var els=document.querySelectorAll('[class*="event"],[class*="match"],a');
            for(var i=0;i<els.length;i++){var t=(els[i].textContent||'');
            if(/ v /i.test(t)&&els[i].getBoundingClientRect().width>40){els[i].click();return;}}
        """)
        time.sleep(8)
        logs = driver.get_log("performance")
    except Exception as e:
        print("FAIL", str(e)[:100])
        driver.quit()
        return

    api_calls = set()
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        if m.get("method") == "Network.requestWillBeSent":
            u = m["params"]["request"]["url"]
            if "/api/" in u and "fortebet" in u:
                api_calls.add(u.split("?")[0])
    print("ForteBet API calls (from match page):")
    for u in sorted(api_calls):
        print("   ", u)
    driver.quit()


if __name__ == "__main__":
    probe()
