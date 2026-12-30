"""LiveScore.com lineups and backup live data over plain HTTP (no browser).

Fallback lineup source for matches where gismo has no lineup (most level 2-3
matches).  Lineups were present for National League South matches that
Sportradar did not carry at all.  Also the backup live source (score / clock /
incidents) for lmtsupport-2 matches when FlashScore lacks the match or stalls.

    https://prod-cdn-public-api.livescore.com/v1/api/app/date/soccer/<YYYYMMDD>/3?MD=1
    https://prod-cdn-public-api.livescore.com/v1/api/app/lineups/soccer/<Eid>?locale=en
    .../scoreboard/soccer/<Eid>?locale=en    live state (+ Trh1/Trh2 HT score)
    .../incidents/soccer/<Eid>?locale=en     goals / cards (IT 63 = assist)
    .../statistics/soccer/<Eid>?locale=en    team stats (top leagues only, else {})
    .../info/soccer/<Eid>?locale=en          venue + referee
    .../H2H/soccer/<Eid>?locale=en           previous meetings
    .../form-e/soccer/<Eid>?limit=10         last matches

Day list events: Eid, T1/T2[0].Nm (team names), Esd (kickoff YYYYMMDDHHMMSS in
UTC+3, the "/3" in the URL).  Lineup players: Pos 1-4 = starter by line
(GK / DEF / MID / FWD; 0 = starter in older feeds), 5 = substitute, 10 = coach;
Snu shirt number, Pon position name, team Fo formation (see lineups()).

Scoreboard (verified 2026-12-28, Borneo v Madura): Tr1/Tr2 score; Eps status
"NS" / "HT" / "FT" / "AET" / "AP" / "Postp." ... or the minute "46'", "90+2'";
Esid 10 half time, 3 2nd half; Eds actual kickoff (YYYYMMDDHHMMSS UTC, unlike
the day list); Etm {ATm: epoch ms, RTm: match time ms at ATm} while running
(2nd-half restart RTm 2700000, ~6 s after FlashScore's stage start).
Incidents: Incs {period: [incident | {Incs: [goal, assist]}]}, Nm 1/2 team,
Min / MinEx minute, Sc score after, IT type code (INCIDENT_IT).
"""
from __future__ import annotations

import json
import re
import threading
import time
from datetime import datetime, timedelta, timezone

from Database.Get_data.sportybet_api.flashscore_api import (
    best_candidate, _form_pct_wdl, _h2h_text, _recent_form_text,
)
from Database.Get_data.sportybet_api.lineup_norm import enrich_static

API = "https://prod-cdn-public-api.livescore.com/v1/api/app"
TZ = timezone(timedelta(hours=3))

_day_cache = {}
_lu_cache = {}
_tls = threading.local()            # keep-alive session, one per thread (.http)

STATUS = {
    "NS": "scheduled", "HT": "halftime", "FT": "ended", "AET": "after extra time",
    "AP": "after penalties", "Pen.": "penalties", "ET": "extra time", "BT": "extra time",
    "Postp.": "postponed", "Canc.": "cancelled", "Aband.": "abandoned", "Int.": "interrupted",
    "Susp.": "interrupted", "Awrd.": "awarded",
}
DEAD = {"postponed", "cancelled", "abandoned", "awarded"}
ENDED = {"ended", "after extra time", "after penalties"}

# IT code -> event_type (flashscore_api.INCIDENT_TYPES names); 63 is the assist
# nested on a goal, not a separate event
INCIDENT_IT = {36: "Goal", 37: "Goal", 39: "Goal", 38: "Penalty missed",
               43: "Yellow card", 44: "Red card", 45: "Red card",
               62: "Video assistant referee"}
GOAL_IT = {36, 37, 39}
ASSIST_IT = 63

# statistics key -> gismo/flashscore column suffix (checked against FlashScore
# for Coventry v Chelsea 2026-12-27: Pss 28/72 possession, Cos 5/1 corners,
# Gks 1/4 saves, Goa 2/4 goal kicks)
STAT_KEYS = {"Pss": "ball_possession", "Shon": "shots_on_target", "Shof": "shots_off_target",
             "Shbl": "shots_blocked", "Cos": "corner_kicks", "Ofs": "offsides", "Fls": "fouls",
             "Ths": "throw_ins", "Gks": "saves", "Goa": "goal_kicks", "Ycs": "yellow_cards",
             "Rcs": "red_cards", "Xg": "expected_goals_xg", "Shwd": "hit_the_woodwork",
             "Crs": "crosses_accurate"}


def _get(path: str, timeout: int = 20):
    # keep-alive session (a fresh TLS connection per call costs ~0.7 s)
    from curl_cffi import requests as creq

    try:
        s = getattr(_tls, "http", None)
        if s is None:
            s = _tls.http = creq.Session(impersonate="chrome")
        r = s.get(API + path, timeout=timeout)
    except Exception:
        _tls.http = None
        raise
    if r.status_code != 200:
        raise RuntimeError(f"livescore {path}: HTTP {r.status_code}")
    return r.json()


def _esd_epoch(esd):
    try:
        return datetime.strptime(str(esd), "%Y%m%d%H%M%S").replace(tzinfo=TZ).timestamp()
    except (TypeError, ValueError):
        return None


def day_events(date_str: str, max_age: float = 600.0) -> list:
    hit = _day_cache.get(date_str)
    if hit and time.time() - hit[0] < max_age:
        return hit[1]
    j = _get(f"/date/soccer/{date_str}/3?MD=1")
    out = []
    for s in j.get("Stages") or []:
        for e in s.get("Events") or []:
            try:
                out.append({"id": e["Eid"], "home": e["T1"][0]["Nm"], "away": e["T2"][0]["Nm"],
                            "start_ts": _esd_epoch(e.get("Esd")),
                            "league": f"{s.get('Cnm', '')} {s.get('Snm', '')}".strip()})
            except (KeyError, IndexError):
                continue
    _day_cache[date_str] = (time.time(), out)
    return out


def find_match(home: str, away: str, start_ts):
    start_ts = float(start_ts)
    if start_ts > 1e12:
        start_ts /= 1000.0
    d = datetime.fromtimestamp(start_ts, TZ)
    cands = []
    for dd in (d, d - timedelta(days=1), d + timedelta(days=1)):
        try:
            cands += [(e, e["home"], e["away"], e["start_ts"]) for e in day_events(dd.strftime("%Y%m%d"))]
        except Exception:
            continue
    ev, _sc = best_candidate(home, away, start_ts, cands)
    return ev


def _pname(p: dict) -> str:
    return p.get("Snm") or " ".join(x for x in (p.get("Fn"), p.get("Ln")) if x) or ""


_LINE_POS = {1: "Goalkeeper", 2: "Defender", 3: "Midfielder", 4: "Forward"}
# Pon values that are not a position (Pos 0 feeds / unplaced substitutes)
_PON_PLACEHOLDER = {"UNKNOWN_PERSON_TYPE", "Substitute player", "COACH"}


def _player(p: dict) -> dict:
    # same keys / types as live_runner's gismo lineup columns (shirt "no" is a string there)
    no = p.get("Snu")
    pon = p.get("Pon")
    pos = ((pon if pon not in _PON_PLACEHOLDER else None)
           or _LINE_POS.get(p.get("Pos")) or _LINE_POS.get(p.get("PosS")))
    return {"name": _pname(p), "no": None if no in (None, "") else str(no), "pos": pos}


def _lineups_json(eid: str, timeout: int = 20) -> dict:
    hit = _lu_cache.get(eid)
    if hit and time.time() - hit[0] < 20:
        return hit[1]
    j = _get(f"/lineups/soccer/{eid}?locale=en", timeout)
    _lu_cache[eid] = (time.time(), j if isinstance(j, dict) else {})
    return _lu_cache[eid][1]


def lineups(eid: str, timeout: int = 20) -> dict:
    """{} until published, else static-footer keys home_/away_lineup, _substitutes, _coach, _formation.

    Lu[].Tnb 1 home / 2 away, Fo formation list ([4, 3, 3]).  Ps[].Pos: 1-4
    starter by line (GK / DEF / MID / FWD; 0 in older feeds), 5 substitute
    (PosS = line), 10 coach; Snu shirt number, Pon position name.  Before
    kick-off the feed often carries only the coaches -> still {}.
    """
    j = _lineups_json(eid, timeout)
    out = {}
    for t in j.get("Lu") or []:
        side = {1: "home", 2: "away"}.get(t.get("Tnb"))
        if not side:
            continue
        ps = t.get("Ps") or []
        starters = [_player(p) for p in ps if p.get("Pos") in (0, 1, 2, 3, 4)]
        subs = [_player(p) for p in ps if p.get("Pos") == 5]
        coach = next((_pname(p) for p in ps if p.get("Pos") == 10), "")
        if starters:
            out[f"{side}_lineup"] = json.dumps(starters, ensure_ascii=False)
            out[f"{side}_substitutes"] = json.dumps(subs, ensure_ascii=False)
            if coach:
                out[f"{side}_coach"] = coach
            fo = t.get("Fo")
            if isinstance(fo, (list, tuple)) and fo:
                out[f"{side}_formation"] = "-".join(str(x) for x in fo)
            elif isinstance(fo, str) and fo.strip():
                out[f"{side}_formation"] = fo.strip()
    return enrich_static(out)


# --------------------------------------------------------------------------- #
# Live state (backup live source)
# --------------------------------------------------------------------------- #
def _utc_epoch(v):
    try:
        return datetime.strptime(str(v), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return None


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def core(eid: str, timeout: int = 20) -> dict:
    """Same keys as flashscore_api.core() plus minute / minute_extra / clock_at.

    stage_start is only known for the 1st half (Eds kickoff); clock_at =
    (epoch, match seconds) from Etm while the clock runs.
    """
    j = _get(f"/scoreboard/soccer/{eid}?locale=en", timeout)
    eps = str(j.get("Eps") or "").strip()
    m = re.match(r"^(\d+)(?:\+(\d+))?'$", eps)
    minute = extra = None
    if m:
        minute, extra = int(m.group(1)), int(m.group(2) or 0)
        if minute > 90:
            stage = "extra time"
        elif minute > 45 or j.get("Esid") == 3:
            stage = "2nd half"
        else:
            stage = "1st half"
    else:
        stage = STATUS.get(eps, "")
    kickoff = _utc_epoch(j.get("Eds"))
    etm = j.get("Etm") or {}
    clock_at = None
    if etm.get("ATm") and etm.get("RTm") is not None:
        clock_at = (float(etm["ATm"]) / 1000.0, float(etm["RTm"]) / 1000.0)
    finished = stage in ENDED or stage in DEAD
    return {
        "status": 3 if finished else 1 if stage in ("scheduled", "") else 2,
        "stage_code": eps,
        "stage": stage,
        "stage_start": kickoff if stage == "1st half" else None,
        "kickoff": kickoff,
        "score_home": _int(j.get("Tr1")),
        "score_away": _int(j.get("Tr2")),
        "finished": finished,
        "minute": minute,
        "minute_extra": extra,
        "clock_at": clock_at,
        "ht_score_home": _int(j.get("Trh1")),
        "ht_score_away": _int(j.get("Trh2")),
        "venue": ((j.get("Venue") or {}).get("Vnm")
                  if isinstance(j.get("Venue"), dict) else None) or j.get("Vnm"),
    }


def clock_seconds(c: dict, now: float = None):
    """LiveScore match clock: Etm anchor, else 1st-half kickoff, else the minute."""
    now = now or time.time()
    stage = c.get("stage")
    if stage == "halftime":
        return 45 * 60
    if stage not in ("1st half", "2nd half", "extra time"):
        return None
    if c.get("clock_at"):
        at, sec = c["clock_at"]
        return int(sec + max(0.0, now - at))
    if stage == "1st half" and c.get("stage_start"):
        return max(0, int(now - c["stage_start"]))
    if c.get("minute"):
        return (c["minute"] + (c.get("minute_extra") or 0) - 1) * 60 + 30
    return None


def _ls_subs(eid: str, timeout: int = 20) -> list:
    """Paired substitutions from lineups Subs (IT 4 out / IT 5 in)."""
    try:
        j = _lineups_json(eid, timeout)
    except Exception:
        return []
    raw = ((j.get("Subs") or {}).get("2")
           or (j.get("Subs") or {}).get(2)
           or [])
    by_id = {}
    for s in raw:
        pid = s.get("ID") or s.get("Aid")
        if pid:
            by_id[str(pid)] = s
    out, seen = [], set()
    for s in raw:
        if s.get("IT") != 4:
            continue
        oid = str(s.get("ID") or s.get("Aid") or "")
        iid = str(s.get("IDo") or "")
        if not oid or oid in seen:
            continue
        seen.add(oid)
        inn = by_id.get(iid) or {}
        base, ex = _int(s.get("Min")), _int(s.get("MinEx"))
        label = None if base is None else (f"{base}'+{ex}" if ex else f"{base}'")
        team = {1: "home", 2: "away"}.get(s.get("Nm"))
        player_out = s.get("Pn") or _pname(s)
        player_in = inn.get("Pn") or (_pname(inn) if inn else None)
        out.append({
            "id": f"ls:sub:{base}:{ex}:{s.get('Nm')}:{oid}:{iid}",
            "event_minute": label,
            "minute": base,
            "event_type": "Substitution",
            "fs_type": "IT4",
            "event_team": team,
            "player": player_out,
            "score_after": None,
            "assist": None,
            "player_out": player_out,
            "player_in": player_in,
            "injury": None,
        })
    return out


def incidents(eid: str, timeout: int = 20) -> list:
    """Goals / cards / paired subs in flashscore_api.incidents() shape (ids prefixed 'ls:')."""
    j = _get(f"/incidents/soccer/{eid}?locale=en", timeout)
    out, prev = [], (0, 0)
    for per in sorted((j.get("Incs") or {}), key=lambda p: _int(p) or 0):
        for g in sorted(j["Incs"][per] or [], key=lambda g: (_int(g.get("Min")) or 0, _int(g.get("MinEx")) or 0)):
            nested = g.get("Incs") or [g]
            assist = next((x.get("Pn") for x in nested if x.get("IT") == ASSIST_IT and x.get("Pn")), None)
            for i in nested:
                typ = INCIDENT_IT.get(i.get("IT"))
                if not typ:
                    continue
                base, ex = _int(i.get("Min")), _int(i.get("MinEx"))
                label = None if base is None else (f"{base}'+{ex}" if ex else f"{base}'")
                team = {1: "home", 2: "away"}.get(i.get("Nm"))
                sc = i.get("Sc") if isinstance(i.get("Sc"), list) and len(i["Sc"]) == 2 else None
                score_after = None
                if i.get("IT") in GOAL_IT and sc:
                    # credited side = whose score went up (own goals carry the scorer's Nm)
                    if sc[0] > prev[0]:
                        team = "home"
                    elif sc[1] > prev[1]:
                        team = "away"
                    prev = (sc[0], sc[1])
                    score_after = f"{sc[0]}:{sc[1]}"
                rec = {
                    "id": f"ls:{per}:{base}:{ex}:{i.get('IT')}:{i.get('Nm')}:{i.get('Pn') or i.get('ID')}",
                    "event_minute": label,
                    "minute": base,
                    "event_type": typ,
                    "fs_type": f"IT{i.get('IT')}",
                    "event_team": team,
                    "player": i.get("Pn"),
                    "score_after": score_after,
                    "assist": assist if i.get("IT") in GOAL_IT else None,
                    "player_out": None,
                    "player_in": None,
                    "injury": None,
                }
                out.append(rec)
    out.extend(_ls_subs(eid, timeout))
    return out


def stats(eid: str, timeout: int = 20) -> dict:
    """Full-match team stats as home_/away_<column> ({} below the top leagues)."""
    j = _get(f"/statistics/soccer/{eid}?locale=en", timeout)
    out = {}
    for t in j.get("Stat") or []:
        side = {1: "home", 2: "away"}.get(t.get("Tnb"))
        if not side:
            continue
        for k, col in STAT_KEYS.items():
            if t.get(k) is not None:
                try:
                    out[f"{side}_{col}"] = float(t[k])
                except (TypeError, ValueError):
                    pass
    return out


def info(eid: str, timeout: int = 20) -> dict:
    """Venue / referee from /info.  Missing values are omitted."""
    j = _get(f"/info/soccer/{eid}?locale=en", timeout)
    out = {}
    venue = j.get("Vnm") or ((j.get("Venue") or {}).get("Vnm")
                             if isinstance(j.get("Venue"), dict) else None)
    if venue:
        out["venue"] = venue
    town = j.get("Vcy")
    if town:
        out["venue_town"] = town
    refs = j.get("Refs") or []
    ref = next((r.get("Nm") for r in refs if isinstance(r, dict) and r.get("Nm")), None)
    if ref:
        out["referee"] = ref
    return out


def _team_name(side):
    t = (side or [None])[0] if isinstance(side, list) else side
    return (t or {}).get("Nm") or "" if isinstance(t, dict) else ""


def _team_id(side):
    t = (side or [None])[0] if isinstance(side, list) else side
    return str((t or {}).get("ID") or "") if isinstance(t, dict) else ""


def _ls_wdl(ev, team_id):
    hs, as_ = _int(ev.get("Tr1")), _int(ev.get("Tr2"))
    if hs is None or as_ is None or not team_id:
        return None, None, None, None
    home_id, away_id = _team_id(ev.get("T1")), _team_id(ev.get("T2"))
    ours_home = team_id == home_id
    if team_id not in (home_id, away_id):
        return None, hs, as_, None
    if hs == as_:
        letter = "D"
    elif (hs > as_) == ours_home:
        letter = "W"
    else:
        letter = "L"
    opp = _team_name(ev.get("T2") if ours_home else ev.get("T1"))
    return letter, hs, as_, opp


def h2h_form(eid: str, timeout: int = 20) -> dict:
    """Form % / recent-form text / h2h headline from LS form + H2H, same keys as gismo."""
    out = {}
    try:
        form = _get(f"/form-e/soccer/{eid}?limit=10&locale=en", timeout)
    except Exception:
        form = {}
    t1 = ((form.get("T1") or [None])[0] or {}) if isinstance(form, dict) else {}
    t2 = ((form.get("T2") or [None])[0] or {}) if isinstance(form, dict) else {}
    for side, team in (("home", t1), ("away", t2)):
        tid = str(team.get("ID") or "")
        rows = []
        for ev in team.get("EL") or []:
            if str(ev.get("Eid") or "") == str(eid):
                continue
            letter, hs, as_, opp = _ls_wdl(ev, tid)
            if letter:
                rows.append({"wdl": letter, "home_score": hs, "away_score": as_, "opp": opp})
        letters = [r["wdl"] for r in rows]
        pct = _form_pct_wdl(letters)
        if pct is not None:
            out[f"{side}_form_pct"] = f"{pct}%"
        text = _recent_form_text(rows, pct)
        if text:
            out[f"{side}_recent_form"] = text
    try:
        h2h = _get(f"/H2H/soccer/{eid}?locale=en", timeout)
    except Exception:
        h2h = {}
    meetings = []
    for ev in (h2h.get("H2H") or []) if isinstance(h2h, dict) else []:
        if str(ev.get("Eid") or "") == str(eid):
            continue
        hs, as_ = _int(ev.get("Tr1")), _int(ev.get("Tr2"))
        if hs is None or as_ is None:
            continue
        winner = "home" if hs > as_ else "away" if as_ > hs else None
        meetings.append({"id": ev.get("Eid"), "home": _team_name(ev.get("T1")),
                         "away": _team_name(ev.get("T2")), "home_score": hs,
                         "away_score": as_, "winner": winner})
    text = _h2h_text(meetings)
    if text:
        out["h2h_previous_meetings"] = text
        out["h2h_matches"] = meetings[:10]
    if out:
        out["form_source"] = "livescore"
    return out

