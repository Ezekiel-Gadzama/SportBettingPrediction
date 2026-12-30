"""
Shared Cloudflare helpers for the Selenium Chrome used by the loader chain.

Each source has its own challenge shape:
  * Sofascore  - page loads, but API fetch() answers {"error":{"code":403,"reason":"challenge"}}
  * FBref      - document is the "Just a moment..." interstitial
  * FotMob     - page has a Turnstile box but __NEXT_DATA__ is still rendered
  * WhoScored  - paid API (Apify); anti-bot is handled on the provider side

These helpers:
  * challenge_present(driver)  - detects the interstitial by title/body text
  * wait_for_clear(driver, s)  - polls until it clears (JS challenge solves itself)
  * goto_with_clear(driver,u)  - navigates, polls, reloads now and then
  * try_clear(driver)          - reload sofascore.com and wait for the challenge
"""
from __future__ import annotations

import time

MARKERS = (
    "just a moment",
    "performing security verification",
    "verify you are human",
    "checking your browser",
    "attention required",
    "cf-challenge",
    "turnstile",
)


def challenge_present(driver) -> bool:
    try:
        title = (driver.title or "").lower()
        body = driver.execute_script(
            "return document.body ? (document.body.innerText || '').slice(0, 2000) : '';") or ""
        s = (title + " " + body).lower()
        return any(m in s for m in MARKERS)
    except Exception:
        return False


def wait_for_clear(driver, timeout_s: int = 45, poll_s: float = 3.0) -> bool:
    """Poll until the Cloudflare interstitial disappears (JS challenge solves)."""
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        if not challenge_present(driver):
            return True
        time.sleep(poll_s)
    return not challenge_present(driver)


def goto_with_clear(driver, url: str, timeout_s: int = 45, reload_every: int = 15) -> bool:
    """Navigate; if a Cloudflare interstitial shows, wait and reload until it clears."""
    try:
        driver.get(url)
    except Exception:
        return False
    time.sleep(2)
    t0 = time.time()
    last_reload = time.time()
    while time.time() - t0 < timeout_s:
        if not challenge_present(driver):
            return True
        time.sleep(3)
        if time.time() - last_reload > reload_every:
            try:
                driver.refresh()
            except Exception:
                pass
            last_reload = time.time()
    return not challenge_present(driver)


def try_clear(driver, url: str = "https://www.sofascore.com/", timeout_s: int = 30) -> bool:
    """Reload the (Sofascore) page and wait to see if Cloudflare clears."""
    return goto_with_clear(driver, url, timeout_s=timeout_s)
