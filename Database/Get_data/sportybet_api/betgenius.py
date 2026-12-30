"""SportyBet live state for BET_GENIUS matches — browser-free.

Probed on sr:match:77795398 (Tru-Juice FC vs Molynes, liveSource BET_GENIUS
id 111111114789555) while the match was live at HT 2:0:

  commonThumbnailEvents and factsCenter/event expose the same live fields:
    setScore, gameScore, pointScore, playedSeconds, matchStatus, period,
    remainingTimeInPeriod, status, eventSource.liveSource
  bgEvent is false.  Neither payload has comments, a timeline, or incidents.
  The odds socket subscribed, but status topics pushed nothing in 12 s and
  odds topics pushed nothing at HT (factsCenter still listed 26 markets).

This module reads only those real fields.  It does not invent events.
Score / clock / period come from the live list (no extra factsCenter poll).
"""
from __future__ import annotations

import time

from Database.Get_data.sportybet_api import api_data
from Database.Get_data.sportybet_api import source_breaker as sb

FIRST_HALF_STATUSES = {
    "h1", "1h", "1st", "1st half", "ht", "halftime", "half time",
}
SECOND_HALF_STATUSES = {
    "h2", "2h", "2nd", "2nd half",
}
FINISHED_STATUSES = {
    "ended", "finished", "ft", "aet", "pen", "after extra time",
    "after penalties", "match finished", "postponed", "cancelled",
    "abandoned",
}


def live_source_type(ev) -> str:
    src = ((ev or {}).get("eventSource") or {}).get("liveSource") or {}
    return str(src.get("sourceType") or "")


def live_source_id(ev) -> str:
    src = ((ev or {}).get("eventSource") or {}).get("liveSource") or {}
    return str(src.get("sourceId") or "")


def source_label(ev) -> str:
    """'betgenius' when SportyBet's live feed is BET_GENIUS, else 'sportybet'."""
    return "betgenius" if live_source_type(ev) == "BET_GENIUS" else "sportybet"


def parse_score(ev):
    ss = (ev or {}).get("setScore")
    if not ss and (ev or {}).get("gameScore"):
        gs = ev.get("gameScore")
        ss = gs[0] if isinstance(gs, (list, tuple)) and gs else gs
    try:
        h, a = (int(x) for x in str(ss).split(":")[:2])
        return h, a
    except (TypeError, ValueError):
        return None


def parse_played_seconds(ev):
    s = (ev or {}).get("playedSeconds")
    try:
        mm, rest = str(s).split(":", 1)
        return int(mm) * 60 + int(float(rest))
    except (TypeError, ValueError):
        return None


def match_status(ev) -> str:
    return str((ev or {}).get("matchStatus") or "").strip()


def is_finished(ev) -> bool:
    ms = match_status(ev).lower()
    st = str((ev or {}).get("status") or "")
    return ms in FINISHED_STATUSES or st in ("2", "3", "ended")


def is_second_half(ev) -> bool:
    return match_status(ev).lower() in SECOND_HALF_STATUSES


def is_first_half_or_ht(ev) -> bool:
    """True while the match is live and has not entered the second half."""
    if not ev or is_finished(ev) or is_second_half(ev):
        return False
    ms = match_status(ev).lower()
    if ms in FIRST_HALF_STATUSES:
        return True
    # Live with a first-half clock and no H2/FT label yet.
    played = parse_played_seconds(ev)
    st = str(ev.get("status") or "")
    return st in ("1", "4") and played is not None and played <= 45 * 60 + 30


def can_drive_score_clock(ev) -> bool:
    """True when the live-list/factsCenter item has a usable score and clock."""
    if not ev:
        return False
    if parse_score(ev) is None:
        return False
    return parse_played_seconds(ev) is not None or bool(match_status(ev))


def parse_state(ev):
    """Score / clock / period from a live-list or factsCenter event, or None."""
    if not can_drive_score_clock(ev):
        return None
    score = parse_score(ev)
    played = parse_played_seconds(ev)
    ms = match_status(ev)
    low = ms.lower()
    if low in SECOND_HALF_STATUSES or is_finished(ev):
        period = "2nd"
        stage = "2nd half" if not is_finished(ev) else (low or "ended")
    elif low in ("ht", "halftime", "half time"):
        period = "1st"
        stage = "halftime"
    elif low and low not in FIRST_HALF_STATUSES and (played or 0) >= 90 * 60:
        period = "2nd"          # extra time / penalties: not "1st half" again
        stage = "extra time"
    else:
        period = "1st"
        stage = "1st half"
    return {
        "score_home": score[0],
        "score_away": score[1],
        "played_seconds": played,
        "playedSeconds": ev.get("playedSeconds"),
        "matchStatus": ms,
        "period": period,
        "stage": stage,
        "status": ev.get("status"),
        "finished": is_finished(ev),
        "live_source_type": live_source_type(ev),
        "live_source_id": live_source_id(ev),
        "label": source_label(ev),
        "bgEvent": ev.get("bgEvent"),
    }


def live_item(match_id, events=None):
    """This match on SportyBet's live list (`events`), or None."""
    mid = str(match_id).split(":")[-1]
    for ev in events or []:
        if str(ev.get("eventId") or "").split(":")[-1] == mid:
            return ev
    return None


# One live-list response serves every process that needs one (runners + match check).
LIST_KEY = "sportybet_livelist_shared"
LIST_GAP = 60.0         # s between two live-list requests of ALL processes together


def shared_live_events(max_age=LIST_GAP, before_request=None):
    """(events without markets, epoch they were fetched, True when THIS call sent the request).

    Raises sb.CoolingDown when no request is allowed now (SportyBet is cooling down,
    or another process asked less than LIST_GAP s ago) and nothing recent is stored."""
    def claim(st):
        now = time.time()
        if 0 <= now - st.get("at", 0) <= max_age:
            return ("have", st["events"], st["at"]), False
        if 0 <= now - st.get("asked", 0) < LIST_GAP:
            return ("wait", None, 0), False
        if sb.blocked(sb.LIVELIST) and sb.until(sb.LIVELIST) > now:
            return ("wait", None, 0), False
        st["asked"] = now
        return ("ask", None, 0), True
    what, events, at = sb._transact(LIST_KEY, claim, ("wait", None, 0))
    if what == "have":
        return events, at, False
    if what == "wait":
        raise sb.CoolingDown("live list: asked moments ago or cooling down")

    def fetch():
        if before_request:
            before_request()
        return api_data.list_live_events(timeout=20)
    out = [{k: v for k, v in e.items() if k != "markets"} for e in sb.call(sb.LIVELIST, fetch) or []]
    at = time.time()

    def store(st):
        st.update(at=at, events=out)
        return None, True
    sb._transact(LIST_KEY, store, None)
    return out, at, True
