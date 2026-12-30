"""Capture BC.Game's per-match odds API call (Sportradar SPT)."""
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
    driver.set_page_load_timeout(45)
    try:
        driver.get("https://bc.game/sports")
        time.sleep(8)
        # click into football
        driver.execute_script("""
            var els=document.querySelectorAll('a,[class*="sport"],[class*="event"],div');
            for(var i=0;i<els.length;i++){var t=(els[i].textContent||'').trim().toLowerCase();
            var r=els[i].getBoundingClientRect();
            if(r.width>30&&r.height>8&&(t==='football'||t==='soccer')){els[i].click();return;}}
        """)
        time.sleep(6)
        driver.execute_script("""
            var els=document.querySelectorAll('a,[class*="event"],[class*="match"]');
            for(var i=0;i<els.length;i++){var t=(els[i].textContent||'');
            var r=els[i].getBoundingClientRect();
            if(r.width>60&&r.height>12&&(/ v /i.test(t)||/ vs /i.test(t))){els[i].click();return;}}
        """)
        time.sleep(8)
        logs = driver.get_log("performance")
    except Exception as e:
        print("FAIL", str(e)[:100])
        driver.quit()
        return

    odds_calls = []
    for entry in logs:
        try:
            m = json.loads(entry["message"])["message"]
        except Exception:
            continue
        if m.get("method") == "Network.requestWillBeSent":
            u = m["params"]["request"]["url"]
            if "sptpub.com" in u and any(k in u for k in ("event", "market", "odds", "prematch", "live")):
                odds_calls.append(u)
    print("BC.Game odds API calls:")
    for u in sorted(set(odds_calls)):
        print("   ", u[:200])
    driver.quit()


if __name__ == "__main__":
    probe()
