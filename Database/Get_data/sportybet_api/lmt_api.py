"""
Save the Sportradar LMT (gismo) JSON endpoints that the SportyBet page itself loads.

The Match Tracker page fetches signed gismo URLs; their signatures are visible in
window.performance.getEntriesByType('resource'). We collect those URLs and re-fetch
them from the page context (same-origin/CORS fine), saving each payload to

    Database/Data/lmt_api/<match_id>/<endpoint>.json

These give data the DOM does not expose:
  * match_timeline    - exact event `seconds`, X/Y coords, type, card, situation,
                        possible_event flags, ballcoordinates
  * stats_match_situation - per-minute situation series (safe/dangerous/attack)
  * match_detailsextended - full stat ids/values
  * match_lineup / match_squads (empty for some matches)
"""
from __future__ import annotations

import json
import re
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[3] / "Database" / "Data" / "lmt_api"


def _resource_urls(driver):
    js = ("return performance.getEntriesByType('resource').map(function(e){return e.name;})"
          ".filter(function(n){return n.indexOf('/gismo/')>=0;});")
    try:
        return driver.execute_script(js) or []
    except Exception:
        return []


def _endpoint_of(url: str):
    m = re.search(r"/gismo/([^/?#]+)", url)
    return m.group(1) if m else None


def _fetch_text(driver, url: str):
    js = ("var done=arguments[arguments.length-1];"
          "fetch(arguments[0]).then(function(r){return r.text();})"
          ".then(function(t){done(t);}).catch(function(e){done('ERR '+e);});")
    try:
        return driver.execute_async_script(js, url)
    except Exception:
        return None


def save_lmt_api(driver, match_id) -> list:
    """Fetch + save all gismo endpoints the page has loaded for this match."""
    urls = _resource_urls(driver)
    if not urls:
        print("[LMT-API] no gismo resource URLs found")
        return []
    outdir = BASE_DIR / str(match_id)
    outdir.mkdir(parents=True, exist_ok=True)
    saved = []
    for u in urls:
        ep = _endpoint_of(u)
        if not ep:
            continue
        t = _fetch_text(driver, u)
        if not t or t.startswith("ERR "):
            continue
        try:
            j = json.loads(t)
        except Exception:
            continue
        try:
            (outdir / f"{ep}.json").write_text(json.dumps(j, ensure_ascii=False), encoding="utf-8")
            saved.append(ep)
        except Exception as e:
            print(f"[WARN] lmt api save {ep}: {e}")
    print(f"[LMT-API] saved {len(saved)} endpoints -> {outdir}: {sorted(set(saved))}")
    return saved
