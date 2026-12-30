"""Resolve a calendar ``EventRef`` to rows in each bookmaker's catalog."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Iterable

from sportbetting.core.models import EventRef
from sportbetting.core.team_match import same_fixture_teams, start_within_ms

_SR_NUMERIC = re.compile(r"(?:sr:match:)?(\d{6,12})")


@dataclass(frozen=True)
class ResolvedCatalogRow:
    """One bookmaker list/API row that matches the calendar fixture."""

    native_event_id: str
    home: str
    away: str
    start_ts_ms: int | None
    matched_by: str  # sportradar_id | team_names | team_names+time
    raw: dict[str, Any] | None = None


def sportradar_tail(event_id: str | None) -> str | None:
    if not event_id:
        return None
    s = str(event_id).strip()
    if s.isdigit():
        return s
    m = _SR_NUMERIC.search(s)
    return m.group(1) if m else None


def payload_contains_sr(payload: Any, sr_match_id: str) -> bool:
    blob = json.dumps(payload, ensure_ascii=False) if not isinstance(payload, str) else payload
    return sr_match_id in blob or f"sr:match:{sr_match_id}" in blob


def extract_sr_from_row(row: dict[str, Any]) -> str | None:
    for key in (
        "eventId",
        "event_id",
        "matchId",
        "match_id",
        "id",
        "betradarId",
        "brMatchId",
        "providerId",
    ):
        if key in row:
            tail = sportradar_tail(str(row[key]))
            if tail:
                return tail
    return None


def _row_teams(row: dict[str, Any]) -> tuple[str, str]:
    home = (
        row.get("homeTeamName")
        or row.get("homeTeam")
        or row.get("home")
        or row.get("participantHomeName")
        or row.get("homeName")
        or ""
    )
    away = (
        row.get("awayTeamName")
        or row.get("awayTeam")
        or row.get("away")
        or row.get("participantAwayName")
        or row.get("awayName")
        or ""
    )
    if isinstance(home, dict):
        home = home.get("name") or home.get("title") or ""
    if isinstance(away, dict):
        away = away.get("name") or away.get("title") or ""
    return str(home), str(away)


def _row_start_ms(row: dict[str, Any]) -> int | None:
    for key in (
        "estimateStartTime",
        "startTime",
        "start_ts_ms",
        "kickoff",
        "date",
        "estimatedStartTime",
    ):
        v = row.get(key)
        if v is None:
            continue
        try:
            iv = int(v)
            if iv < 10_000_000_000:  # seconds
                return iv * 1000
            return iv
        except (TypeError, ValueError):
            continue
    return None


def iter_event_dicts(payload: Any) -> Iterable[dict[str, Any]]:
    """Walk common list shapes (UOF upcoming, BetWay events, Kaizen lists)."""
    if isinstance(payload, list):
        for item in payload:
            if isinstance(item, dict):
                yield item
        return
    if not isinstance(payload, dict):
        return
    for key in (
        "events",
        "Events",
        "items",
        "data",
        "matches",
        "matchList",
        "eventList",
        "results",
    ):
        block = payload.get(key)
        if isinstance(block, list):
            yield from (x for x in block if isinstance(x, dict))
        elif isinstance(block, dict):
            yield from iter_event_dicts(block)


def find_in_catalog(
    catalog: Any,
    calendar: EventRef,
    *,
    prefer_sportradar: bool = True,
    time_tolerance_ms: int = 90 * 60 * 1000,
) -> ResolvedCatalogRow | None:
    """
    Pick the catalog row for ``calendar``.

    Order: exact sr id on row → sr id anywhere in row blob → teams (+ kickoff).
    """
    sr = calendar.sr_match_id
    team_candidates: list[dict[str, Any]] = []

    for row in iter_event_dicts(catalog):
        if prefer_sportradar:
            tail = extract_sr_from_row(row)
            if tail and tail == sr:
                h, a = _row_teams(row)
                return ResolvedCatalogRow(
                    native_event_id=str(row.get("eventId") or row.get("id") or tail),
                    home=h or calendar.home,
                    away=a or calendar.away,
                    start_ts_ms=_row_start_ms(row),
                    matched_by="sportradar_id",
                    raw=row,
                )
            if payload_contains_sr(row, sr):
                h, a = _row_teams(row)
                return ResolvedCatalogRow(
                    native_event_id=str(row.get("eventId") or row.get("id") or f"sr:match:{sr}"),
                    home=h or calendar.home,
                    away=a or calendar.away,
                    start_ts_ms=_row_start_ms(row),
                    matched_by="sportradar_id",
                    raw=row,
                )
        team_candidates.append(row)

    for row in team_candidates:
        h, a = _row_teams(row)
        if not h and not a:
            continue
        if not same_fixture_teams(calendar.home, calendar.away, h, a):
            continue
        kick = _row_start_ms(row)
        if not start_within_ms(calendar.start_ts_ms, kick, tolerance_ms=time_tolerance_ms):
            continue
        native = (
            str(row.get("eventId") or row.get("id") or row.get("matchId") or "")
            or f"sr:match:{sr}"
        )
        matched_by = "team_names+time" if calendar.start_ts_ms and kick else "team_names"
        return ResolvedCatalogRow(
            native_event_id=native,
            home=h,
            away=a,
            start_ts_ms=kick,
            matched_by=matched_by,
            raw=row,
        )
    return None


def verify_response_fixture(
    calendar: EventRef,
    response_home: str,
    response_away: str,
    *,
    strict: bool = False,
) -> bool:
    """Reject odds payloads that clearly belong to a different match."""
    if not response_home and not response_away:
        return True
    ok = same_fixture_teams(calendar.home, calendar.away, response_home, response_away)
    if ok or not strict:
        return ok or not strict
    return False