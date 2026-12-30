"""Canonical fixed-outcome football markets for cross-book arbitrage.

Variable-outcome markets (correct score, anytime goalscorer, winning margin
with open-ended lines, player props) are excluded — they do not share a fixed
outcome set across books at scrape time.
"""
from __future__ import annotations

import re
from collections import defaultdict
from typing import Any

from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds

# Sportradar / UOF market ids with stable outcome sets (football).
# Composite ids without fixed columns in the ML scraper are omitted.
_FIXED_UOF_MARKET_IDS: frozenset[str] = frozenset({
    "1",      # 1X2
    "10",     # Double chance
    "11",     # Draw no bet
    "12",     # Home no bet / away no bet family (outcomes fixed per match)
    "13",     # Away no bet
    "14",     # European handicap (hcp in specifier)
    "16",     # Asian handicap
    "18",     # Over/Under total goals
    "19", "20",  # Home / away team O/U
    "26",     # Odd/even (SportyBet / MSport UOF id)
    "29",     # GG/NG
    "30",     # Home odd/even
    "31",     # Away odd/even
    "35", "37", "36", "48",  # composites / special — skip
    "41",     # correct score — NOT fixed across books at line level → excluded via name
    "47",     # HT/FT (9 outcomes)
    "60",     # 1st half 1x2
    "68",     # 1st half O/U
    "74",     # 1st half odd/even
    "75",     # 1st half GG/NG
    "83",     # 2nd half 1x2
    "95",     # 2nd half GG/NG
    "446", "447",  # team to score in both halves (yes/no)
    "546", "547",  # composites — skip
})

_NAME_BLOCKLIST = re.compile(
    r"correct\s*score|goalscor|anytime|player\s|margin|exact\s*goals|"
    r"winning\s*margin|goal\s*bounds|excluded\s*number|combo|&\s*",
    re.I,
)

_OUTCOME_ALIASES: dict[str, str] = {
    "1": "home",
    "2": "draw",
    "3": "away",
    "home": "home",
    "draw": "draw",
    "away": "away",
    "1x": "1x",
    "x2": "x2",
    "12": "12",
    "yes": "yes",
    "no": "no",
    "over": "over",
    "under": "under",
    "odd": "odd",
    "even": "even",
}


def _parse_specifier(spec: str | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for part in (spec or "").split("|"):
        if "=" in part:
            a, b = part.split("=", 1)
            out[a.strip()] = b.strip()
    return out


def _outcome_key_from_desc(desc: str, *, market_id: str) -> str | None:
    d = (desc or "").strip().lower()
    if market_id == "1":
        if d in ("1", "home"):
            return "home"
        if d in ("x", "draw"):
            return "draw"
        if d in ("2", "away"):
            return "away"
    if d in _OUTCOME_ALIASES:
        return _OUTCOME_ALIASES[d]
    if d.startswith("over"):
        return "over"
    if d.startswith("under"):
        return "under"
    # HT/FT: desc like "1/1", "1/X" — keep normalized token
    if "/" in d and len(d) <= 5:
        return d.replace(" ", "")
    return re.sub(r"[^a-z0-9/+.-]+", "_", d) or None


# SportyBet / MSport factsCenter ids (verified live + prematch payloads).
_UOF_ID_TO_TYPE: dict[str, str] = {
    "1": "1x2",
    "10": "double_chance",
    "11": "draw_no_bet",
    "14": "european_handicap",
    "16": "asian_handicap",
    "18": "total_goals",
    "19": "home_total_goals",
    "20": "away_total_goals",
    "26": "odd_even",
    "29": "both_teams_score",
    "47": "ht_ft",
    "60": "1st_half_1x2",
    "68": "1st_half_total_goals",
    "74": "1st_half_odd_even",
    "75": "1st_half_both_teams_score",
    "83": "2nd_half_1x2",
    "95": "2nd_half_both_teams_score",
}

# Full outcome set required before cross-book arb on a market type.
_REQUIRED_OUTCOME_KEYS: dict[str, frozenset[str]] = {
    "1x2": frozenset({"home", "draw", "away"}),
    "double_chance": frozenset({"1x", "x2", "12"}),
    "draw_no_bet": frozenset({"home", "away"}),
    "both_teams_score": frozenset({"yes", "no"}),
    "odd_even": frozenset({"odd", "even"}),
    "1st_half_odd_even": frozenset({"odd", "even"}),
    "1st_half_both_teams_score": frozenset({"yes", "no"}),
    "2nd_half_both_teams_score": frozenset({"yes", "no"}),
    "total_goals": frozenset({"over", "under"}),
    "home_total_goals": frozenset({"over", "under"}),
    "away_total_goals": frozenset({"over", "under"}),
    "1st_half_total_goals": frozenset({"over", "under"}),
    "european_handicap": frozenset({"home", "draw", "away"}),
    "asian_handicap": frozenset({"home", "away"}),
    "1st_half_1x2": frozenset({"home", "draw", "away"}),
    "2nd_half_1x2": frozenset({"home", "draw", "away"}),
}


def required_outcome_keys(market_type: str) -> frozenset[str] | None:
    """Fixed keys for this market type, or None if not enforced (e.g. HT/FT)."""
    return _REQUIRED_OUTCOME_KEYS.get(market_type)


# Markets whose outcomes overlap (double chance: 1X/12/X2 share results) or
# carry a push (draw-no-bet: a draw refunds, so it is not guaranteed profit).
# They are NOT valid as a standalone arb, but participate in cross-market
# combinations (e.g. DC "1X" + 1X2 "2" covers {home, draw, away} exactly).
NOT_STANDALONE_ARB = frozenset({"double_chance", "draw_no_bet"})


def is_standalone_arb_market(market_type: str) -> bool:
    """True when a market's outcomes alone form a complete, disjoint cover."""
    return (market_type or "").strip().lower() not in NOT_STANDALONE_ARB


def _name_matches_market_type(name: str, market_type: str) -> bool:
    """Reject id/name mismatches from composite or mis-tagged payloads."""
    nm = (name or "").strip().lower()
    if not nm:
        return True
    if ("&" in nm or " and " in nm) and not market_type.startswith("uof_"):
        return False
    # OR of AND-groups (every token in a group must appear in the name).
    _alt: dict[str, tuple[tuple[str, ...], ...]] = {
        "odd_even": (("odd",),),
        "both_teams_score": (("gg",), ("both teams",)),
        "ht_ft": (("ht/ft",), ("halftime",)),
        "1st_half_total_goals": (("1st half", "over"), ("1st half", "under")),
        "1st_half_odd_even": (("1st half", "odd"),),
        "1st_half_both_teams_score": (("1st half", "gg"),),
        "2nd_half_1x2": (("2nd half",),),
        "2nd_half_both_teams_score": (("2nd half", "gg"),),
        "home_total_goals": (("home",),),
        "away_total_goals": (("away",),),
    }
    alts = _alt.get(market_type)
    if not alts:
        return True
    return any(all(tok in nm for tok in group) for group in alts)


def market_type_from_uof(market_id: str, name: str) -> str | None:
    mid = str(market_id)
    if mid not in _FIXED_UOF_MARKET_IDS:
        return None
    nm = (name or "").strip()
    if _NAME_BLOCKLIST.search(nm):
        return None
    mtype = _UOF_ID_TO_TYPE.get(mid)
    if mtype:
        if not _name_matches_market_type(nm, mtype):
            return None
        return mtype
    return f"uof_{mid}"


def is_fixed_outcome_market(market_id: str, name: str) -> bool:
    return market_type_from_uof(market_id, name) is not None


def market_board_key(
    market_type: str,
    specifier: dict[str, str],
    *,
    period: str | None = None,
) -> str:
    parts = [market_type]
    if period:
        parts.append(period)
    for k in sorted(specifier):
        parts.append(f"{k}={specifier[k]}")
    return "|".join(parts)


def normalize_uof_market(
    event: EventRef,
    market: dict[str, Any],
    outcome_rows: list[dict[str, Any]],
    bookmaker: BookmakerId,
    *,
    fetched_at: float,
) -> MarketBoard | None:
    mid = str(market.get("id") or market.get("market_id") or "")
    name = market.get("name") or ""
    mtype = market_type_from_uof(mid, name)
    if not mtype:
        return None
    spec = _parse_specifier(market.get("specifier"))
    bkey = market_board_key(mtype, spec)
    board = MarketBoard(
        board_key=bkey,
        market_type=mtype,
        specifier=spec,
        event=event,
    )
    for row in outcome_rows:
        if not row.get("isActive", row.get("active", True)):
            continue
        try:
            odds = float(row.get("odds"))
        except (TypeError, ValueError):
            continue
        if odds <= 1.0:
            continue
        okey = _outcome_key_from_desc(row.get("desc") or "", market_id=mid)
        if not okey:
            continue
        q = OutcomeOdds(
            outcome_key=okey,
            label=str(row.get("desc") or okey),
            decimal_odds=odds,
            bookmaker=bookmaker,
            market_id=mid,
            outcome_id=str(row.get("id") or row.get("outcome_id") or ""),
            active=True,
            fetched_at=fetched_at,
            raw_desc=str(row.get("desc") or ""),
        )
        board.outcomes.setdefault(okey, {})[bookmaker] = q
    req = required_outcome_keys(mtype)
    if req is not None and set(board.outcomes.keys()) != req:
        return None
    if mtype == "ht_ft" and len(board.outcomes) < 9:
        return None
    if len(board.outcomes) < 2:
        return None
    return board


def merge_boards(boards: list[MarketBoard]) -> dict[str, MarketBoard]:
    """Merge boards that share board_key + event."""
    merged: dict[str, MarketBoard] = {}
    for b in boards:
        ek = f"{b.event.sr_match_id}::{b.board_key}"
        if ek not in merged:
            merged[ek] = MarketBoard(
                board_key=b.board_key,
                market_type=b.market_type,
                specifier=dict(b.specifier),
                event=b.event,
            )
        target = merged[ek]
        for okey, by_book in b.outcomes.items():
            target.outcomes.setdefault(okey, {}).update(by_book)
    return merged


def boards_from_uof_event(
    event_data: dict[str, Any],
    bookmaker: BookmakerId,
    *,
    fetched_at: float,
    canonical_event: EventRef | None = None,
) -> list[MarketBoard]:
    """Build MarketBoard list from a factsCenter/event payload."""
    eid = event_data.get("eventId") or ""
    home = event_data.get("homeTeamName") or event_data.get("home") or ""
    away = event_data.get("awayTeamName") or event_data.get("away") or ""
    if canonical_event is not None:
        from sportbetting.core.event_resolver import verify_response_fixture

        if home or away:
            verify_response_fixture(
                canonical_event, str(home), str(away), strict=False,
            )
        ev = canonical_event
    else:
        ev = EventRef.from_sr_event_id(
            str(eid), home, away,
            start_ts_ms=event_data.get("estimateStartTime"),
        )
    by_market: dict[tuple[str, str], list[dict]] = defaultdict(list)
    markets_meta: dict[tuple[str, str], dict] = {}
    for m in event_data.get("markets") or []:
        key = (str(m.get("id")), m.get("specifier") or "")
        markets_meta[key] = m
        for o in m.get("outcomes") or []:
            by_market[key].append({
                "id": o.get("id"),
                "desc": o.get("desc"),
                "odds": o.get("odds"),
                "isActive": o.get("isActive", True),
            })
    out: list[MarketBoard] = []
    for key, rows in by_market.items():
        meta = markets_meta[key]
        mb = normalize_uof_market(ev, meta, rows, bookmaker, fetched_at=fetched_at)
        if mb:
            out.append(mb)
    return out