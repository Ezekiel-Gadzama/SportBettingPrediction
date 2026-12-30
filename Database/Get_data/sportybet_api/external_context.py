"""
External match-context hierarchy (best -> worst):

    whoscored (paid API)  >  sofascore  >  fbref  >  fotmob  >  none

* fetch_external_context()  : tries the hierarchy best -> worst and returns the
  first source that actually has lineup data (sets `lineup_source`).
* upgrade_static_footer()   : after the match, keeps retrying every source that
  ranks ABOVE the one currently stored in the footer (e.g. a FotMob footer is
  upgraded to FBref when FBref becomes reachable, then to Sofascore, then
  WhoScored) and rewrites the `# STATIC CONTEXT` block of the snapshot CSV.
"""
from __future__ import annotations

import csv
import importlib
import io
import time

from Database.Get_data.sportybet_api.lineup_norm import enrich_static

HIERARCHY = ["whoscored", "sofascore", "fbref", "fotmob"]  # best -> worst
RANK = {"none": 0, "fotmob": 1, "fbref": 2, "sofascore": 3, "whoscored": 4}

_LOADER_SPEC = {
    "whoscored": ("Database.Get_data.sportybet_api.whoscored_loader", "load_whoscored_lineups"),
    "sofascore": ("Database.Get_data.sportybet_api.sofascore_loader", "load_external_lineups"),
    "fbref": ("Database.Get_data.sportybet_api.fbref_loader", "load_fbref_lineups"),
    "fotmob": ("Database.Get_data.sportybet_api.fotmob_loader", "load_fotmob_lineups"),
}


def _get_loader(name):
    """Import and return the loader callable for `name` (None if missing)."""
    spec = _LOADER_SPEC.get(name)
    if not spec:
        return None
    try:
        mod = importlib.import_module(spec[0])
        return getattr(mod, spec[1], None)
    except Exception as e:
        print(f"[EXTERNAL] loader {name} import failed: {e}")
        return None


def _has_lineup(r: dict) -> bool:
    return bool(r.get("home_lineup") or r.get("home_formation")
                or r.get("away_lineup") or r.get("away_formation"))


def _call_loader(name, match_id, home_team, away_team):
    fn = _get_loader(name)
    if fn is None:
        return {}
    try:
        return enrich_static(fn(match_id, home_team, away_team) or {})
    except Exception as e:
        print(f"[EXTERNAL] {name} failed: {type(e).__name__}: {e}")
        return {}


def fetch_external_context(match_id, home_team: str = "", away_team: str = "") -> dict:
    """Try the hierarchy best -> worst; return the first source with lineup data."""
    if not (home_team and away_team):
        return {}
    for name in HIERARCHY:
        r = _call_loader(name, match_id, home_team, away_team)
        if _has_lineup(r):
            r["lineup_source"] = name
            print(f"[EXTERNAL] lineup source: {name}")
            return r
        print(f"[EXTERNAL] no usable lineup from {name}")
    print("[EXTERNAL] no lineup source available -> N/A")
    return {}


def rewrite_static_footer(csv_path: str, updates: dict) -> bool:
    """Merge `updates` into the '# STATIC CONTEXT' key,value block of a snapshot CSV."""
    try:
        with open(csv_path, "r", encoding="utf-8", newline="") as f:
            lines = f.readlines()
        idx = None
        for i, ln in enumerate(lines):
            if ln.startswith("# STATIC CONTEXT"):
                idx = i
                break
        if idx is None:
            return False
        head = lines[:idx + 1]
        block_txt = "".join(lines[idx + 1:])
        rows = list(csv.reader(block_txt.splitlines()))
        kv, order = {}, []
        for r in rows:
            if len(r) >= 2:
                if r[0] not in kv:
                    order.append(r[0])
                kv[r[0]] = r[1]
        for k, v in updates.items():
            if k not in kv:
                order.append(k)
            kv[k] = v
        out = io.StringIO()
        w = csv.writer(out)
        for k in order:
            w.writerow([k, kv[k]])
        with open(csv_path, "w", encoding="utf-8", newline="") as f:
            f.write("".join(head))
            f.write(out.getvalue())
        return True
    except Exception as e:
        print(f"[WARN] rewrite footer: {e}")
        return False


def upgrade_static_footer(csv_path: str, match_id, home_team: str, away_team: str,
                          current_source: str = "none", attempts: int = 15,
                          interval_s: int = 120) -> bool:
    """Retry every source that ranks ABOVE the current one; upgrade the footer
    whenever a better source becomes reachable (e.g. fotmob -> fbref -> sofascore).

    Blocks the caller for up to attempts*interval_s. Returns True if upgraded at
    least once.
    """
    current = current_source if current_source in RANK else "none"
    upgraded = False
    for i in range(attempts):
        candidates = [s for s in HIERARCHY if RANK[s] > RANK.get(current, 0)]
        if not candidates:
            return upgraded
        for name in candidates:  # HIERARCHY is best -> worst
            if name == "sofascore":
                # try to re-clear Cloudflare by reloading the Sofascore page first
                try:
                    from Database.Get_data.sportybet_api.sofascore_loader import refresh_sofascore_session
                    refresh_sofascore_session()
                except Exception:
                    pass
            r = _call_loader(name, match_id, home_team, away_team)
            if _has_lineup(r):
                r["lineup_source"] = name
                if rewrite_static_footer(csv_path, r):
                    print(f"[EXTERNAL] footer upgraded {current} -> {name} (attempt {i + 1})")
                    upgraded = True
                current = name
                break
        print(f"[EXTERNAL] upgrade check {i + 1}/{attempts} (current={current})")
        if current == HIERARCHY[0]:
            return upgraded
        time.sleep(interval_s)
    print("[EXTERNAL] gave up upgrading footer")
    return upgraded
