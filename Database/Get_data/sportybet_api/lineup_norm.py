"""Lineup normalisation shared by every lineup source (gismo, LiveScore,
Sofascore, FotMob, ...) so ML features do not depend on `lineup_source`.

Player objects in the <side>_lineup / <side>_substitutes JSON keep the raw
`name`, `no`, `pos` and gain:

    line      'Goalkeeper' | 'Defender' | 'Midfielder' | 'Forward' | None
    name_std  'First Last' display name (accents kept)

Observed `pos` values (2026-12-28):
    gismo (Sportradar) position name: Goalie, Central defender, Right back,
        Left back, Central midfielder, Left winger, Right winger, Forward, None
        (subs always None, starters None for matches without formation); gismo
        matchpos G / D / M / F puts wingers in M, so winger -> Midfielder here.
    LiveScore Pon: Goalkeeper, Defender, Midfielder, Forward (placeholders
        UNKNOWN_PERSON_TYPE / Substitute player are dropped in livescore_api).
    Sofascore position letters G / D / M / F.
    FotMob positionId: numeric pitch-grid code (11 goalkeeper, 3x defence,
        ..., 10x/11x attack) - not observed in our data yet.
"""
from __future__ import annotations

import json
import re
import unicodedata

LINES = ("Goalkeeper", "Defender", "Midfielder", "Forward")

_ABBR = {
    "g": "Goalkeeper", "gk": "Goalkeeper", "gl": "Goalkeeper",
    "d": "Defender", "df": "Defender", "def": "Defender", "cb": "Defender", "lb": "Defender",
    "rb": "Defender", "lwb": "Defender", "rwb": "Defender", "wb": "Defender", "sw": "Defender",
    "m": "Midfielder", "mf": "Midfielder", "mid": "Midfielder", "cm": "Midfielder",
    "dm": "Midfielder", "cdm": "Midfielder", "am": "Midfielder", "cam": "Midfielder",
    "lm": "Midfielder", "rm": "Midfielder", "lw": "Midfielder", "rw": "Midfielder",
    "f": "Forward", "fw": "Forward", "fwd": "Forward", "a": "Forward", "st": "Forward",
    "cf": "Forward", "ss": "Forward",
}

# checked in order: "defensive / attacking midfielder" must hit midfield
# before defen / attack, "wing back" must hit back before wing
_KEYWORDS = (
    ("Goalkeeper", ("goal", "keeper")),
    ("Midfielder", ("midfield", "playmaker")),
    ("Defender", ("back", "defen", "sweeper", "libero")),
    ("Midfielder", ("wing",)),
    ("Forward", ("forward", "striker", "attack")),
)


def position_line(pos) -> str | None:
    """Raw position from any source -> one of LINES, or None when unknown."""
    if pos is None or isinstance(pos, bool):
        return None
    if isinstance(pos, (int, float)):
        # FotMob positionId pitch grid (tens digit = row)
        n = int(pos)
        if n == 11:
            return "Goalkeeper"
        if 20 <= n < 40:
            return "Defender"
        if 40 <= n < 90:
            return "Midfielder"
        if 90 <= n < 130:
            return "Forward"
        return None
    s = str(pos).strip().lower()
    if not s:
        return None
    if s.isdigit():
        return position_line(int(s))
    if s in _ABBR:
        return _ABBR[s]
    s = s.replace("-", " ").replace("_", " ")
    for line, words in _KEYWORDS:
        if any(w in s for w in words):
            return line
    return None


def name_norm(name) -> str:
    """'Last, First' -> 'First Last'; whitespace collapsed; accents kept."""
    if not name:
        return ""
    s = re.sub(r"\s+", " ", str(name)).strip()
    parts = [x.strip() for x in s.split(",")]
    if len(parts) == 2 and all(parts):
        s = f"{parts[1]} {parts[0]}"
    return s


_TRANSLIT = str.maketrans({"ø": "o", "Ø": "o", "æ": "ae", "Æ": "ae", "ł": "l", "Ł": "l",
                           "đ": "d", "Đ": "d", "ß": "ss", "ı": "i", "þ": "th", "Þ": "th",
                           "œ": "oe", "Œ": "oe", "ð": "d"})


def name_key(name) -> str:
    """Matching key across sources: name_norm, lowercase, no accents / punctuation."""
    s = name_norm(name).translate(_TRANSLIT)
    s = "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))
    s = re.sub(r"[^a-z0-9 ]+", " ", s.lower())
    return re.sub(r"\s+", " ", s).strip()


def enrich_player(p: dict) -> dict:
    """Add `line` (unless the producer already set one) and `name_std` in place."""
    if p.get("line") is None:
        p["line"] = position_line(p.get("pos"))
    p["name_std"] = name_norm(p.get("name"))
    return p


def enrich_static(static: dict) -> dict:
    """Enrich the lineup JSON in a static-footer dict in place (idempotent).

    Also adds <side>_lineup_defenders / _midfielders / _forwards when every
    starter has a known line.  Never raises.
    """
    if not isinstance(static, dict):
        return static
    for side in ("home", "away"):
        for key in (f"{side}_lineup", f"{side}_substitutes"):
            raw = static.get(key)
            try:
                arr = json.loads(raw) if isinstance(raw, str) else raw
            except ValueError:
                continue
            if not isinstance(arr, list):
                continue
            arr = [enrich_player(p) if isinstance(p, dict) else p for p in arr]
            static[key] = json.dumps(arr, ensure_ascii=False) if isinstance(raw, str) else arr
            if key.endswith("_lineup") and arr and all(isinstance(p, dict) and p.get("line") for p in arr):
                for line, col in (("Defender", "defenders"), ("Midfielder", "midfielders"),
                                  ("Forward", "forwards")):
                    static[f"{side}_lineup_{col}"] = sum(p["line"] == line for p in arr)
    return static
