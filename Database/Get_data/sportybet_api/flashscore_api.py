"""FlashScore live data over plain HTTP (no browser).

Used for matches where Sportradar's LMT ("gismo") has no live tracker
(coverage.lmtsupport == 2: SportyBet offers live odds but gismo has no
score / clock / events / stats), and as an extra-stats source for every
covered match (xG, big chances, passes, tackles ... that gismo never has).

Feed
----
    https://local-global.flashscore.ninja/2/x/feed/<feed>
    header  x-fsign: SW9D1eZo        (unofficial; may change)

    f_1_<dayOffset>_3_en_1  football day list (offset vs today, tz UTC+3)
    dc_1_<id>               core: status, stage, stage start, score
    df_sui_1_<id>           incidents (goals, cards, subs, VAR) plus nested
                            Assistance / Substitution-In / injury and MIT
                            referee / venue (parse_feed keeps the first key only)
    df_st_1_<id>            team statistics (Match / 1st Half / 2nd Half)
    df_hh_1_<id>            last matches + head-to-head (form / h2h fallback)

    GraphQL  https://2.ds.lsapp.eu/pq_graphql?_hash=<hash>&eventId=<id>&projectId=2
    dlie2                   official lineups (ninja df_li is empty)
    dmpe2                   missing players + injury reason when published

Records are '~'-separated, fields '¬'-separated, key/value split by '÷'.

dc_1_ fields (verified 2026-12-28):
    DA  1 scheduled / 2 live / 3 finished
    DB  stage: 12 1st half, 38 half time, 13 2nd half, 3 finished,
        6 extra time, 7 penalties, 10 after ET, 11 after pens,
        4 postponed, 5 cancelled, 36 interrupted, 37 abandoned, 54 awarded
    DD  epoch when the current stage started (FlashScore's clock anchor)
    DC  scheduled kickoff epoch
    DE/DF  current score home/away

Verified against Sportradar level-1/2 matches (Thai FA Cup, National League
South, NPFL): live score, stage, incidents and team stats while gismo had none.
"""
from __future__ import annotations

import json
import re
import threading
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher

from Database.Get_data.sportybet_api.lineup_norm import enrich_static

FEED = "https://local-global.flashscore.ninja/2/x/feed/"
HEADERS = {"x-fsign": "SW9D1eZo", "Referer": "https://www.flashscore.com/",
           "Accept": "*/*"}
GQL = "https://2.ds.lsapp.eu/pq_graphql"
GQL_HEADERS = {"Referer": "https://www.flashscore.com/", "Accept": "application/json",
               "Origin": "https://www.flashscore.com"}
GQL_PROJECT = "2"
TZ_HOURS = 3                       # the "_3_" in the day-list URL

STAGE = {
    "12": "1st half", "38": "halftime", "13": "2nd half", "3": "ended",
    "6": "extra time", "7": "penalties", "10": "after extra time",
    "11": "after penalties", "4": "postponed", "5": "cancelled",
    "36": "interrupted", "37": "abandoned", "54": "awarded",
}
DEAD_STAGES = {"postponed", "cancelled", "abandoned", "awarded"}

# FlashScore stat name -> existing gismo-derived column suffix (home_/away_<suffix>).
# These are only written when gismo did not provide the same column.
CORE_STATS = {
    "ball possession": "ball_possession",
    "total shots": "attempts",
    "shots on target": "shots_on_target",
    "shots off target": "shots_off_target",
    "blocked shots": "shots_blocked",
    "corner kicks": "corner_kicks",
    "offsides": "offsides",
    "fouls": "fouls",
    "free kicks": "free_kicks",
    "throw ins": "throw_ins",
    "throw-ins": "throw_ins",
    "goal kicks": "goal_kicks",
    "yellow cards": "yellow_cards",
    "red cards": "red_cards",
    "goalkeeper saves": "saves",
    "substitutions": "substitutions",
}

INCIDENT_TYPES = {
    "goal": "Goal", "own goal": "Goal", "yellow card": "Yellow card",
    "red card": "Red card", "yellow card / red card": "Red card",
    "substitution - in": "Substitution", "substitution - out": "Substitution",
    "substitution": "Substitution", "var": "Video assistant referee",
    "missed penalty": "Penalty missed", "penalty missed": "Penalty missed",
}


# --------------------------------------------------------------------------- #
# HTTP + parsing
# --------------------------------------------------------------------------- #
_tls = threading.local()            # keep-alive sessions, one per thread (.feed, .gql)


def _get(feed: str, timeout: int = 20, tries: int = 3) -> str:
    # keep-alive session: a fresh TLS connection per call costs ~0.7 s, which
    # the live runner's 1 row/s loop cannot afford (~0.15 s when reused)
    from curl_cffi import requests as creq

    last = None
    for i in range(tries):
        try:
            s = getattr(_tls, "feed", None)
            if s is None:
                s = _tls.feed = creq.Session(impersonate="chrome")
            r = s.get(FEED + feed, headers=HEADERS, timeout=timeout)
            if r.status_code == 200:
                return r.text
            last = f"HTTP {r.status_code}"
        except Exception as e:  # network hiccup: retry on a new connection
            last = repr(e)[:120]
            _tls.feed = None
        if i < tries - 1:
            time.sleep(1 + i)
    raise RuntimeError(f"flashscore {feed}: {last}")


def _gql(hsh: str, fid: str, timeout: int = 20, tries: int = 3) -> dict:
    """Persisted GraphQL query.  Empty / unpublished data is a 200 with nulls."""
    from curl_cffi import requests as creq

    url = f"{GQL}?_hash={hsh}&eventId={fid}&projectId={GQL_PROJECT}"
    last = None
    for i in range(tries):
        try:
            s = getattr(_tls, "gql", None)
            if s is None:
                s = _tls.gql = creq.Session(impersonate="chrome")
            r = s.get(url, headers=GQL_HEADERS, timeout=timeout)
            if r.status_code == 200:
                j = r.json()
                if isinstance(j, dict) and j.get("errors") and not j.get("data"):
                    raise RuntimeError(f"flashscore gql {hsh}: {str(j.get('errors'))[:120]}")
                return j if isinstance(j, dict) else {}
            last = f"HTTP {r.status_code}"
        except Exception as e:
            last = repr(e)[:120]
            _tls.gql = None
        if i < tries - 1:
            time.sleep(1 + i)
    raise RuntimeError(f"flashscore gql {hsh} {fid}: {last}")


def parse_feed(text: str) -> list:
    out = []
    for chunk in (text or "").split("~"):
        d = {}
        for f in chunk.split("¬"):
            if "÷" in f:
                k, v = f.split("÷", 1)
                d.setdefault(k, v)
        if d:
            out.append(d)
    return out


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# Team-name matching
# --------------------------------------------------------------------------- #
_DROP = {"fc", "afc", "sc", "cf", "club", "the", "ac", "fk", "sk", "cd", "ca", "sa", "ud"}
_ALIAS = {"utd": "united", "st": "saint", "st.": "saint"}


def norm_name(s: str) -> str:
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).lower()
    s = re.sub(r"\(.*?\)", " ", s)
    s = re.sub(r"[^a-z0-9 ]+", " ", s.replace("&", " and ").replace("-", " "))
    toks = [_ALIAS.get(t, t) for t in s.split()]
    return " ".join(t for t in toks if t not in _DROP)


def _abbr_score(a: str, b: str) -> float:
    """'CS Bamako' vs 'Centre Sportif de Bamako' — initials + shared remaining tokens."""
    ta, tb = a.split(), b.split()

    def one(short, long_):
        if len(short) < 2 or len(long_) < 2:
            return False
        ini = short[0]
        if not (2 <= len(ini) <= 3 and ini.isalpha()):
            return False
        skip = {"de", "of", "the", "da", "do", "du"}
        longs = [t for t in long_ if t not in skip]
        if len(longs) < 2:
            return False
        letters = "".join(t[0] for t in longs)
        if not letters.startswith(ini):
            return False
        rest = set(short[1:])
        return bool(rest) and rest <= set(long_)

    return 0.92 if (one(ta, tb) or one(tb, ta)) else 0.0


def name_sim(a: str, b: str) -> float:
    a, b = norm_name(a), norm_name(b)
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    ta, tb = set(a.split()), set(b.split())
    if ta <= tb or tb <= ta:           # "warin" vs "warin chamrap"
        return 0.95
    abbr = _abbr_score(a, b)
    if abbr:
        return abbr
    return SequenceMatcher(None, a, b).ratio()


def pair_sim(home, away, home2, away2) -> float:
    return min(name_sim(home, home2), name_sim(away, away2))


def best_candidate(home, away, start_ts, cands):
    """cands: iterable of (obj, home2, away2, start2). Name + kickoff-time match."""
    best, best_sc = None, 0.0
    for obj, h2, a2, st2 in cands:
        sc = pair_sim(home, away, h2, a2)
        dt = abs((st2 or 0) - (start_ts or 0)) if start_ts and st2 else None
        if dt is not None and dt <= 30 * 60:
            ok = sc >= 0.6
        elif dt is not None and dt <= 3 * 3600:
            ok = sc >= 0.8
        else:
            ok = start_ts is None and sc >= 0.85
        if ok and sc > best_sc:
            best, best_sc = obj, sc
    return best, best_sc


def closest_candidate(home, away, start_ts, cands):
    """Highest name score near kickoff, even below the accept threshold (for logs)."""
    best, best_sc = None, 0.0
    for obj, h2, a2, st2 in cands:
        sc = pair_sim(home, away, h2, a2)
        dt = abs((st2 or 0) - (start_ts or 0)) if start_ts and st2 else None
        if dt is not None and dt > 3 * 3600:
            continue
        if sc > best_sc:
            best, best_sc = obj, sc
    return best, best_sc


# --------------------------------------------------------------------------- #
# Match lookup
# --------------------------------------------------------------------------- #
_day_cache = {}          # offset -> (fetched_at, events)


def day_events(offset: int, max_age: float = 300.0) -> list:
    """Football events of one day (offset vs today in UTC+3): id, teams, kickoff, status."""
    hit = _day_cache.get(offset)
    if hit and time.time() - hit[0] < max_age:
        return hit[1]
    out, league = [], ""
    for r in parse_feed(_get(f"f_1_{offset}_3_en_1")):
        if r.get("ZA"):
            league = r["ZA"]
        if r.get("AA"):
            out.append({"id": r["AA"], "home": r.get("AE") or "", "away": r.get("AF") or "",
                        "start_ts": _int(r.get("AD")), "status": r.get("AB"),
                        "league": league})
    _day_cache[offset] = (time.time(), out)
    return out


def _day_offset(ts: float) -> int:
    tz = timezone(timedelta(hours=TZ_HOURS))
    return (datetime.fromtimestamp(ts, tz).date() - datetime.now(tz).date()).days


def find_match(home: str, away: str, start_ts=None):
    """FlashScore event dict for (home, away, kickoff epoch) or None."""
    if start_ts:
        start_ts = float(start_ts)
        if start_ts > 1e12:            # SportyBet gives epoch milliseconds
            start_ts /= 1000.0
    d0 = _day_offset(start_ts) if start_ts else 0
    cands = []
    for off in (d0, d0 - 1, d0 + 1):
        if -7 <= off <= 7:
            try:
                cands += [(e, e["home"], e["away"], e["start_ts"]) for e in day_events(off)]
            except Exception:
                continue
    ev, sc = best_candidate(home, away, start_ts, cands)
    if ev:
        ev = dict(ev, match_score=round(sc, 3))
        return ev
    near, nsc = closest_candidate(home, away, start_ts, cands)
    if near:
        # caller may log the miss; keep find_match's public return as None
        find_match.last_miss = {
            "home": home, "away": away, "best_home": near.get("home"),
            "best_away": near.get("away"), "best_id": near.get("id"),
            "score": round(nsc, 3), "league": near.get("league"),
        }
    else:
        find_match.last_miss = {"home": home, "away": away, "score": 0.0}
    return None


find_match.last_miss = None


# --------------------------------------------------------------------------- #
# Per-match feeds
# --------------------------------------------------------------------------- #
def core(fid: str, timeout: int = 20, tries: int = 3) -> dict:
    d = {}
    for r in parse_feed(_get(f"dc_1_{fid}", timeout, tries)):
        for k, v in r.items():
            d.setdefault(k, v)
    stage = STAGE.get(d.get("DB") or "", "")
    return {
        "status": _int(d.get("DA")),           # 1 scheduled / 2 live / 3 finished
        "stage_code": d.get("DB"),
        "stage": stage,
        "stage_start": _int(d.get("DD")),
        "kickoff": _int(d.get("DC")),
        "score_home": _int(d.get("DE")),
        "score_away": _int(d.get("DF")),
        "finished": d.get("DA") == "3" or stage in DEAD_STAGES,
    }


def clock_seconds(c: dict, now: float = None):
    """FlashScore's own match clock: stage start + 0 / 45 min."""
    now = now or time.time()
    if not c.get("stage_start"):
        return None
    el = max(0, int(now - c["stage_start"]))
    if c.get("stage") == "1st half":
        return el
    if c.get("stage") == "2nd half":
        return 45 * 60 + el
    if c.get("stage") == "halftime":
        return 45 * 60
    return None


def _minute_label(ib: str):
    """FlashScore "90+4'" -> gismo style "90'+4"."""
    m = re.match(r"\s*(\d+)(?:\+(\d+))?", ib or "")
    if not m:
        return None, None
    base = int(m.group(1))
    return (f"{base}'+{int(m.group(2))}" if m.group(2) else f"{base}'"), base


def _chunk_fields(chunk: str) -> list:
    out = []
    for f in (chunk or "").split("¬"):
        if "÷" in f:
            k, v = f.split("÷", 1)
            out.append((k, v))
    return out


def _sui_records(text: str) -> list:
    """df_sui chunks as (primary dict, nested IE groups).  Nested Assistance /
    Substitution-In reuse IK/IF (and put IF before the nested IK), so
    parse_feed's setdefault drops them."""
    recs = []
    for chunk in (text or "").split("~"):
        fields = _chunk_fields(chunk)
        if not fields:
            continue
        primary, nested, cur, seen_ik = {}, [], None, False
        for k, v in fields:
            if not seen_ik:
                primary.setdefault(k, v)
                if k == "IK":
                    seen_ik = True
                continue
            # Nested player blocks start at IE (IF/IU come before the nested IK).
            if k == "IE":
                if cur:
                    nested.append(cur)
                cur = {"IE": v}
                continue
            if cur is not None:
                cur.setdefault(k, v)
            elif k in ("IJ", "IL"):
                primary[k] = v
            else:
                primary.setdefault(k, v)
        if cur:
            nested.append(cur)
        recs.append((primary, nested, fields))
    return recs


def incidents(fid: str, timeout: int = 20, tries: int = 3) -> list:
    out = []
    for r, nested, _fields in _sui_records(_get(f"df_sui_1_{fid}", timeout, tries)):
        if not r.get("III") or not r.get("IK"):
            continue
        label, minute = _minute_label(r.get("IB"))
        raw = r["IK"].strip()
        low = raw.lower()
        typ = INCIDENT_TYPES.get(low)
        if low in ("penalty", "penalty awarded"):
            # scored: "Penalty Awarded" + sub-record "Penalty" carrying INX/IOX
            typ = "Goal" if r.get("INX") is not None else "Penalty awarded"
        assist = player_in = None
        for n in nested:
            nk = (n.get("IK") or "").strip().lower()
            if nk == "assistance" and n.get("IF"):
                assist = n["IF"]
            elif nk in ("substitution - in", "substitution") and n.get("IF"):
                player_in = n["IF"]
        player_out = r.get("IF") if "substitution" in low else None
        if low == "substitution - in" and not player_in:
            player_in, player_out = r.get("IF"), player_out
        out.append({
            "id": r["III"],
            "event_minute": label,
            "minute": minute,
            "event_type": typ or raw,
            "fs_type": raw,
            "event_team": {"1": "home", "2": "away"}.get(r.get("IA")),
            "player": r.get("IF"),
            "score_after": (f"{r['INX']}:{r['IOX']}" if r.get("INX") is not None
                            and r.get("IOX") is not None else None),
            "assist": assist,
            "player_out": player_out,
            "player_in": player_in,
            "injury": (r.get("IL") or "").strip() or None,
        })
    return out


def match_detail(fid: str, timeout: int = 20, tries: int = 3) -> dict:
    """Referee / venue / town from df_sui MIT rows, plus HT score when the
    1st-half header carries IG/IH.  Missing keys are omitted, never invented."""
    out = {}
    pending = None
    period = None
    ht_home = ht_away = None
    saw_later = False
    for _primary, _nested, fields in _sui_records(_get(f"df_sui_1_{fid}", timeout, tries)):
        for k, v in fields:
            if k == "AC":
                period = v
                if v and v != "1st Half":
                    saw_later = True
            elif k == "MIT":
                pending = v
                saw_later = True
            elif k == "MIV" and pending:
                if pending == "REF" and v:
                    out.setdefault("referee", v)
                elif pending == "VEN" and v:
                    out.setdefault("venue", v)
                elif pending == "TWN" and v:
                    out.setdefault("venue_town", v)
                pending = None
            elif period == "1st Half" and k == "IG" and v not in (None, ""):
                ht_home = _int(v)
            elif period == "1st Half" and k == "IH" and v not in (None, ""):
                ht_away = _int(v)
    # IG/IH on the 1st-half header is the live score until HT; keep it only
    # after a later period or the MIT footer appears.
    if saw_later and ht_home is not None and ht_away is not None:
        out["ht_score_home"] = ht_home
        out["ht_score_away"] = ht_away
    return {k: v for k, v in out.items() if v not in (None, "")}


def _snake(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return s


def _values(raw: str):
    """'81% (355/441)' -> {'pct':81,'ok':355,'total':441}; '55%' -> 55; '0.97' -> 0.97."""
    raw = (raw or "").strip()
    m = re.match(r"^(-?\d+(?:\.\d+)?)%\s*\((\d+)/(\d+)\)$", raw)
    if m:
        return {"pct": float(m.group(1)), "ok": float(m.group(2)), "total": float(m.group(3))}
    m = re.match(r"^(-?\d+(?:\.\d+)?)%?$", raw)
    if m:
        return float(m.group(1))
    return None


_STAT_PERIOD = {"Match": "", "1st Half": "1st_", "2nd Half": "2nd_"}


def _put_stat(out, side, key, rawv, prefix=""):
    v = _values(rawv)
    col = f"{side}_{prefix}{key}"
    if isinstance(v, dict):
        out.setdefault(col + "_pct", v["pct"])
        out.setdefault(col + "_accurate", v["ok"])
        out.setdefault(col + "_total", v["total"])
    elif v is not None:
        out.setdefault(col, v)


def stats(fid: str, timeout: int = 20, tries: int = 3) -> dict:
    """Full-match team stats -> {'home_<key>': v, 'away_<key>': v, ...}.

    Core stats (CORE_STATS) use the existing gismo column names; every other
    stat gets home_/away_<snake_case name>; "x% (a/b)" values are split into
    _pct / _accurate / _total.  1st/2nd half rows are stored as
    home_1st_<key> / home_2nd_<key> and do not replace the Match columns.
    Returns {} until FlashScore publishes stats.
    """
    out = {}
    period = None
    for r in parse_feed(_get(f"df_st_1_{fid}", timeout, tries)):
        if r.get("SE"):
            period = r["SE"]
        prefix = _STAT_PERIOD.get(period or "")
        if prefix is None or not r.get("SG"):
            continue
        name = r["SG"].strip()
        key = CORE_STATS.get(name.lower()) or _snake(name)
        for side, rawv in (("home", r.get("SH")), ("away", r.get("SI"))):
            _put_stat(out, side, key, rawv, prefix)
    return out


def core_stat_columns() -> set:
    cols = set()
    for suffix in set(CORE_STATS.values()):
        cols.add(f"home_{suffix}")
        cols.add(f"away_{suffix}")
    return cols


def _role_pos(player: dict):
    for role in player.get("playerRoles") or []:
        title = (role.get("title") or "").strip()
        suf = (role.get("suffix") or "").strip()
        if title and title.lower() != "captain" and suf != "(C)":
            return title
    return None


def _formation_lines(formation: dict) -> dict:
    """playerId -> Goalkeeper/Defender/Midfielder/Forward from official rows."""
    lines = {}
    rows = []
    for line in (formation or {}).get("lines") or []:
        for row in sorted(line.get("rows") or [], key=lambda r: r.get("sortKey") or 0):
            ids = [x for x in (row.get("playerIds") or []) if x]
            if ids:
                rows.append(ids)
    if not rows:
        return lines
    for pid in rows[0]:
        lines[pid] = "Goalkeeper"
    outfield = rows[1:]
    if not outfield:
        return lines
    for pid in outfield[0]:
        lines.setdefault(pid, "Defender")
    if len(outfield) == 1:
        return lines
    for pid in outfield[-1]:
        lines.setdefault(pid, "Forward")
    for row in outfield[1:-1]:
        for pid in row:
            lines.setdefault(pid, "Midfielder")
    return lines


def _lu_player(p: dict, line=None) -> dict:
    no = p.get("number")
    pos = _role_pos(p) or line
    name = p.get("listName") or p.get("fieldName") or p.get("name") or ""
    return {"name": name, "no": None if no in (None, "") else str(no), "pos": pos,
            "line": line or None}


def lineups(fid: str, timeout: int = 20, tries: int = 3) -> dict:
    """Official XI from GraphQL dlie2 in livescore_api.lineups() footer keys.

    {} until the starting groups are published.  Predicted XIs (dplie) are
    not fetched and are never stored as the real lineup.
    """
    j = _gql("dlie2", fid, timeout, tries)
    ev = ((j.get("data") or {}).get("findEventById") or {})
    out = {}
    for part in ev.get("eventParticipants") or []:
        side = {"HOME": "home", "AWAY": "away"}.get(((part.get("type") or {}).get("side")))
        if not side:
            continue
        lu = part.get("lineup") or {}
        players = {p.get("id"): p for p in (lu.get("players") or []) if p.get("id")}
        groups = {g.get("groupType"): g.get("playerIds") or [] for g in (lu.get("groups") or [])}
        starter_ids = groups.get("STARTERS") or []
        if len(starter_ids) < 11 or not all(pid in players for pid in starter_ids):
            continue
        formation = lu.get("formation") or {}
        lines = _formation_lines(formation if isinstance(formation, dict) else {})
        starters = [_lu_player(players[pid], lines.get(pid)) for pid in starter_ids]
        subs = [_lu_player(players[pid], lines.get(pid))
                for pid in (groups.get("SUBSTITUTES") or []) if pid in players]
        out[f"{side}_lineup"] = json.dumps(starters, ensure_ascii=False)
        out[f"{side}_substitutes"] = json.dumps(subs, ensure_ascii=False)
        coaches = ((lu.get("coaches") or {}).get("players") or [])
        coach = next((c.get("name") or c.get("listName") for c in coaches
                      if c.get("name") or c.get("listName")), "")
        if coach:
            out[f"{side}_coach"] = coach
        fname = formation.get("name") if isinstance(formation, dict) else None
        if isinstance(fname, str) and fname.strip():
            out[f"{side}_formation"] = fname.strip()
    if not (out.get("home_lineup") or out.get("away_lineup")):
        return {}
    return enrich_static(out)


def missing_players(fid: str, timeout: int = 20, tries: int = 3) -> dict:
    """Confirmed missing players + reason from GraphQL dmpe2.  {} if both lists empty."""
    j = _gql("dmpe2", fid, timeout, tries)
    ev = ((j.get("data") or {}).get("findEventById") or {})
    out = {}
    for part in ev.get("eventParticipants") or []:
        side = {"HOME": "home", "AWAY": "away"}.get(((part.get("type") or {}).get("side")))
        if not side:
            continue
        rows = []
        for m in ((part.get("lineup") or {}).get("missingPlayers") or []):
            pl = m.get("player") or {}
            name = pl.get("listName") or pl.get("name")
            reason = (m.get("reason") or "").strip() or None
            if name:
                rows.append({"name": name, "reason": reason})
        if rows:
            out[f"{side}_missing_players"] = json.dumps(rows, ensure_ascii=False)
    return out


def _wdl(letter: str):
    s = (letter or "").strip().lower()
    if s in ("w", "wo", "win"):
        return "W"
    if s in ("d", "draw"):
        return "D"
    if s in ("l", "lo", "loss"):
        return "L"
    return None


def _form_pct_wdl(letters):
    pts = {"W": 3, "D": 1, "L": 0}
    last5 = [x for x in (letters or []) if x in pts][:5]
    if len(last5) < 5:
        return None
    return round(sum(pts[x] for x in last5) / 15.0 * 100)


def _recent_form_text(rows, form_pct_value=None, n=5):
    parts = []
    for r in rows or []:
        letter = r.get("wdl")
        if letter not in ("W", "D", "L"):
            continue
        opp = r.get("opp") or ""
        hs, as_ = r.get("home_score"), r.get("away_score")
        if hs is None or as_ is None:
            continue
        parts.append(f"{letter} {opp}{hs}:{as_}{opp}")
        if len(parts) >= n:
            break
    if not parts:
        return ""
    text = "".join(parts)
    if form_pct_value is not None:
        text += f"{int(form_pct_value)}%"
    return text


def _h2h_text(meetings):
    ms = list(meetings or [])[:5]
    if not ms:
        return ""
    hw = sum(1 for m in ms if m.get("winner") == "home")
    aw = sum(1 for m in ms if m.get("winner") == "away")
    dr = len(ms) - hw - aw
    return f"PREVIOUS MEETINGS {hw} {dr} {aw} WINS DRAWS WINS"


def _hh_match_row(r, fid):
    if not r.get("KP") or r.get("KP") == fid:
        return None
    hs, as_ = _int(r.get("KU")), _int(r.get("KT"))
    if hs is None or as_ is None:
        return None
    winner = "home" if hs > as_ else "away" if as_ > hs else None
    home = (r.get("FH") or r.get("KJ") or "").lstrip("*")
    away = (r.get("FK") or r.get("KK") or "").lstrip("*")
    side = (r.get("KS") or "").lower()
    opp = away if side == "home" else home if side == "away" else ""
    return {"id": r.get("KP"), "home": home, "away": away, "home_score": hs,
            "away_score": as_, "winner": winner, "wdl": _wdl(r.get("WIS")),
            "opp": opp, "side": side}


def h2h_form(fid: str, home: str = "", away: str = "", timeout: int = 20, tries: int = 3) -> dict:
    """Form % / recent-form text / h2h headline from df_hh, same footer keys as gismo.

    Only the Overall block is used.  The current match is skipped.  Empty
    keys are omitted.
    """
    recs = parse_feed(_get(f"df_hh_1_{fid}", timeout, tries))
    block = None          # overall | skip
    section = None        # home_last | away_last | h2h
    last = {"home": [], "away": []}
    meetings = []
    home_n, away_n = norm_name(home), norm_name(away)
    seen_last = 0
    for r in recs:
        ka = r.get("KA") or ""
        if ka:
            block = "overall" if ka.strip().lower() == "overall" else "skip"
            section = None
            continue
        if block != "overall":
            continue
        kb = r.get("KB") or ""
        if kb:
            low = kb.lower()
            if low.startswith("head-to-head"):
                section = "h2h"
            elif low.startswith("last matches"):
                seen_last += 1
                label = kb.split(":", 1)[-1].strip()
                ln = norm_name(label)
                if home_n and ln and (ln == home_n or home_n in ln or ln in home_n):
                    section = "home"
                elif away_n and ln and (ln == away_n or away_n in ln or ln in away_n):
                    section = "away"
                else:
                    section = "home" if seen_last == 1 else "away"
            else:
                section = None
            continue
        row = _hh_match_row(r, fid)
        if not row:
            continue
        if section in ("home", "away"):
            last[section].append(row)
        elif section == "h2h":
            meetings.append(row)
    out = {}
    for side in ("home", "away"):
        letters = [x["wdl"] for x in last[side] if x.get("wdl")]
        pct = _form_pct_wdl(letters)
        if pct is not None:
            out[f"{side}_form_pct"] = f"{pct}%"
        text = _recent_form_text(last[side], pct)
        if text:
            out[f"{side}_recent_form"] = text
    h2h = _h2h_text(meetings)
    if h2h:
        out["h2h_previous_meetings"] = h2h
        out["h2h_matches"] = meetings[:10]
    if out:
        out["form_source"] = "flashscore"
    return out

