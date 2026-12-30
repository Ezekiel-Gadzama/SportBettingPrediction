"""SportyBet fixture calendar (sr:match ids) for cross-book odds collection."""
from __future__ import annotations

import re
import time
from typing import Any

from sportbetting.core.models import EventRef
from sportbetting.core.team_match import norm_team_name

_CALENDAR_CACHE: dict[str, Any] = {"ts": 0.0, "events": []}
_REFRESH_SEC = 300.0


def _fixture_key(ev: EventRef) -> tuple[str, str]:
    """Order-independent team-name key used to de-dupe live vs upcoming rows."""
    h, a = norm_team_name(ev.home), norm_team_name(ev.away)
    return (min(h, a), max(h, a))


def _kickoff_near(a: int | None, b: int | None, tolerance_ms: int = 3 * 3600 * 1000) -> bool:
    if a is None or b is None:
        return True
    return abs(int(a) - int(b)) <= tolerance_ms


def _finished_status(raw: dict) -> bool:
    st = str(raw.get("matchStatus") or raw.get("status") or "").upper()
    if st in ("FT", "ENDED", "AET", "AP", "POSTPONED", "CANCELLED", "ABANDONED"):
        return True
    played = str(raw.get("playedSeconds") or "")
    if played.strip() in ("90:00", "90:0") and st in ("", "H2", "2H", "FT"):
        return True
    return False


def _parse_clock(s) -> int | None:
    """'38:20' / '90:00' -> seconds, else None."""
    m = re.match(r"^\s*(\d+):(\d{2})\s*$", str(s or ""))
    if not m:
        return None
    return int(m.group(1)) * 60 + int(m.group(2))


def _row_to_event(row: dict, *, is_live: bool = False) -> EventRef | None:
    mid = str(row.get("match_id") or row.get("event_id") or "").split(":")[-1]
    if not mid:
        eid = row.get("eventId")
        if eid:
            mid = str(eid).split(":")[-1]
    if not mid:
        return None
    return EventRef.from_sr_event_id(
        mid,
        row.get("home") or row.get("homeTeamName") or "",
        row.get("away") or row.get("awayTeamName") or "",
        start_ts_ms=row.get("estimateStartTime") or row.get("est"),
        league=row.get("league") or row.get("tournament"),
        is_live=is_live,
        played_seconds=_parse_clock(row.get("playedSeconds") or row.get("played_seconds")),
    )


def live_football(*, skip_finished: bool = True) -> list[EventRef]:
    from Database.Get_data.sportybet_api import live_matches as lm

    out: list[EventRef] = []
    for row in lm.get_live_football_matches():
        if skip_finished and _finished_status(row):
            continue
        if lm.is_srl(row):
            continue
        ev = _row_to_event(row, is_live=True)
        if ev is None:
            continue
        out.append(ev)
    return out


def upcoming_football(*, hours: float = 24.0, max_pages: int = 50) -> list[EventRef]:
    """
    List matches to scan on every other bookmaker.

    SportyBet is the calendar only — arbs may use any subset of books (not
    necessarily SportyBet).
    """
    from Database.Get_data.sportybet_api import upcoming_matches as um

    rows = um.get_upcoming_football_matches(
        time_filter_hours=hours,
        max_pages=max_pages,
    )
    out: list[EventRef] = []
    for row in rows:
        ev = _row_to_event(row)
        if ev:
            out.append(ev)
    return out


def active_football(
    *,
    hours: float = 24.0,
    max_pages: int = 50,
    include_live: bool = True,
    refresh_sec: float = _REFRESH_SEC,
) -> list[EventRef]:
    """Live (in-play) + upcoming fixtures; drops finished live games.

    De-dupes by team names (+ kickoff window) so a fixture that appears in both
    the live list and the upcoming list (possibly under a different sr id) is
    kept once — the live row wins because it carries current in-play status.
    """
    now = time.time()
    if now - float(_CALENDAR_CACHE["ts"]) < refresh_sec and _CALENDAR_CACHE["events"]:
        return list(_CALENDAR_CACHE["events"])

    by_key: dict[tuple[str, str], EventRef] = {}
    # Live rows take priority; we insert them first and keep them on conflict.
    if include_live:
        for ev in live_football(skip_finished=True):
            key = _fixture_key(ev)
            if key not in by_key:
                by_key[key] = ev
    for ev in upcoming_football(hours=hours, max_pages=max_pages):
        key = _fixture_key(ev)
        existing = by_key.get(key)
        if existing is None:
            by_key[key] = ev
            continue
        # same teams already seen — only treat as duplicate when kickoff is near
        if _kickoff_near(existing.start_ts_ms, ev.start_ts_ms):
            continue
        # different kickoff for the same pair of teams (e.g. two legs) — keep both
        by_key[(key[0], key[1], ev.sr_match_id)] = ev

    merged = list(by_key.values())
    _CALENDAR_CACHE["ts"] = now
    _CALENDAR_CACHE["events"] = merged
    return merged