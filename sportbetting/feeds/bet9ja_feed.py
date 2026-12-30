"""Bet9ja NG — "Palimpsest" sportsbook API.

* Prematch: ``GET /desktop/feapi/PalimpsestAjax/GetEventsInDailyBundleV3``
* Live:     ``GET /desktop/feapi/PalimpsestLiveAjax/GetLiveEventsV3``

Response: ``{"R":"OK","D":{"MK":[...market defs], "E":[...events], ...}}``.

Each event carries ``EXTID`` (the **Sportradar** id, same as SportyBet/MSport),
``N`` ("Home - Away") and an inline ``O`` dict of decimal odds keyed
``<marketId>[@<line>]_<outcomeKey>`` (e.g. ``S_1X2_1``, ``S_OU@2.5_O``).
``MK`` maps market ids to names + outcome sign keys (``SGNK``).
"""
from __future__ import annotations

import re
import time
from typing import Any

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.core.team_match import same_fixture_teams
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

_BASE = "https://sports.bet9ja.com/desktop/feapi"
_HEADERS = {"Referer": "https://sports.bet9ja.com/sport/football", "Accept": "application/json"}

# Bet9ja market id -> (canonical market_type, outcome key map, specifier key)
_BET9JA_MARKETS: dict[str, tuple[str, dict[str, str], str]] = {
    "S_1X2": ("1x2", {"1": "home", "X": "draw", "2": "away"}, ""),
    "S_DC": ("double_chance", {"1X": "1x", "12": "12", "X2": "x2"}, ""),
    "S_OU": ("total_goals", {"O": "over", "U": "under"}, "total"),
    "S_GGNG": ("both_teams_score", {"Y": "yes", "N": "no"}, ""),
    "S_OE": ("odd_even", {"OD": "odd", "EV": "even"}, ""),
    "S_1X21T": ("1st_half_1x2", {"1": "home", "X": "draw", "2": "away"}, ""),
    "S_OU1T": ("1st_half_total_goals", {"O": "over", "U": "under"}, "total"),
    "S_HTFT": ("ht_ft", {
        "1/1": "1/1", "1/X": "1/X", "1/2": "1/2", "X/1": "X/1", "X/X": "X/X",
        "X/2": "X/2", "2/1": "2/1", "2/X": "2/X", "2/2": "2/2"}, ""),
    "S_DNB": ("draw_no_bet", {"1": "home", "2": "away"}, ""),
}

# S_HAOU is Home/Away team totals combined — split into two boards.
_HAOU_SPLIT = {
    "OH": ("home_total_goals", "over"),
    "UH": ("home_total_goals", "under"),
    "OA": ("away_total_goals", "over"),
    "UA": ("away_total_goals", "under"),
}

_MARKET_IDS = list(_BET9JA_MARKETS.keys()) + ["S_HAOU"]
_MARKET_IDS.sort(key=len, reverse=True)
_KEY_RE = re.compile(r"^@([\d.]+)_(.+)$")

_CACHE: dict[str, Any] = {"sports": None, "sports_at": 0.0}
_TTL = 300.0


def _fetch(path: str, params: dict | None = None) -> dict:
    r = creq.get(_BASE + path, params=params, headers=_HEADERS, impersonate="chrome", timeout=30)
    if r.status_code != 200:
        raise RuntimeError(f"bet9ja HTTP {r.status_code}")
    j = r.json()
    if j.get("R") not in ("OK", None):
        raise RuntimeError(f"bet9ja result {j.get('R')}")
    return j


def _parse_key(key: str) -> tuple[str | None, str | None, str | None]:
    for mid in _MARKET_IDS:
        if key == mid:
            return mid, None, None
        if key.startswith(mid + "_") or key.startswith(mid + "@"):
            rest = key[len(mid):]
            m = _KEY_RE.match(rest)
            if m:
                return mid, m.group(1), m.group(2)
            if rest.startswith("_"):
                return mid, None, rest[1:]
    return None, None, None


class Bet9jaOddsFeed(OddsFeed):
    def __init__(self):
        self.bookmaker = BOOKMAKERS[BookmakerId.BET9JA]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            has_websocket_odds=True,
            integration="full",
            notes="Palimpsest GetSports + GetEventsInGroupV2 (EXTID = sr id); "
                  "alive-ng Socket.IO push",
        )

    def stream_market_boards(self, event: EventRef, *, max_seconds: float = 60.0):
        """alive-ng Socket.IO push (same UOF stack as SportyBet), HTTP fallback."""
        from sportbetting.feeds.uof_feed import UOFOddsFeed

        uof = UOFOddsFeed(self.bookmaker)
        yield from uof.stream_market_boards(event, max_seconds=max_seconds)

    def offered_event_ids(self) -> set[str]:
        try:
            return set(self._sports_map().keys())
        except Exception:
            return set()

    def _sports_map(self) -> dict[str, dict]:
        """EXTID -> {N (team names), GID (league id)} from GetSports (cached)."""
        now = time.time()
        if _CACHE["sports"] is None or now - _CACHE["sports_at"] > _TTL:
            try:
                _CACHE["sports"] = _fetch("/PalimpsestAjax/GetSports", {"DISP": "1000"})
                _CACHE["sports_at"] = now
            except Exception:
                pass
        m: dict[str, dict] = {}
        pal = (_CACHE.get("sports") or {}).get("D", {}).get("PAL") or {}
        for sport in pal.values():
            if not isinstance(sport, dict):
                continue
            for sgval in (sport.get("SG") or {}).values():
                for gid, gval in (sgval.get("G") or {}).items():
                    for ev in (gval.get("E") or {}).values():
                        if isinstance(ev, dict) and ev.get("EXTID"):
                            m[str(ev["EXTID"])] = {"N": ev.get("N"), "GID": str(gid)}
        return m

    def _group_events(self, gid: str) -> dict[str, dict]:
        """EXTID -> event (with odds) for one league (cached)."""
        now = time.time()
        ck = f"group_{gid}"
        cat = ck + "_at"
        if _CACHE.get(ck) is None or now - _CACHE.get(cat, 0.0) > _TTL:
            try:
                _CACHE[ck] = _fetch("/PalimpsestAjax/GetEventsInGroupV2",
                                    {"GROUPID": gid, "GROUPMARKETID": "1", "SPORTID": "1"})
            except Exception:
                _CACHE[ck] = {"D": {"E": []}}
            _CACHE[cat] = now
        out: dict[str, dict] = {}
        for ev in (_CACHE.get(ck) or {}).get("D", {}).get("E") or []:
            if isinstance(ev, dict) and ev.get("EXTID"):
                out[str(ev["EXTID"])] = ev
        return out

    def _live_event(self, event: EventRef) -> dict | None:
        try:
            j = _fetch("/PalimpsestLiveAjax/GetLiveEventsV3", {"v_cache_version": "1.335.2.253"})
            for ev in (j.get("D") or {}).get("E") or []:
                if isinstance(ev, dict) and str(ev.get("EXTID")) == event.sr_match_id:
                    return ev
        except Exception:
            pass
        return None

    def _resolve_event(self, event: EventRef) -> dict | None:
        # in-play matches must resolve from the live feed first (never prematch)
        if event.is_live:
            ev = self._live_event(event)
            if ev:
                return ev
        meta = self._sports_map().get(event.sr_match_id)
        gid = meta.get("GID") if meta else None
        if not gid:
            for extid, mm in self._sports_map().items():
                names = [x.strip() for x in (mm.get("N") or "").split("-")]
                if len(names) == 2 and same_fixture_teams(event.home, event.away, names[0], names[1]):
                    meta, gid = mm, mm.get("GID")
                    break
        if gid:
            ev = self._group_events(gid).get(event.sr_match_id)
            if ev:
                merged = dict(ev)
                if meta and meta.get("N") and not ev.get("N"):
                    merged["N"] = meta["N"]
                return merged
        # live fallback (for matches that only just went live)
        return self._live_event(event)

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        ev = self._resolve_event(event)
        if not ev:
            raise RuntimeError(f"bet9ja: event {event.sr_match_id} not found")
        return self._boards_from_event(ev, event, fetched_at=time.time())

    def _boards_from_event(self, ev: dict, event: EventRef, *, fetched_at: float) -> list[MarketBoard]:
        boards: list[MarketBoard] = []
        o = ev.get("O") or {}
        # group odds into (market_type, specifier, outcome) with books
        by_board: dict[tuple[str, str], dict[str, OutcomeOdds]] = {}
        for key, raw_odds in o.items():
            mid, line, okey = _parse_key(str(key))
            if not mid:
                continue
            try:
                odds = float(raw_odds)
            except (TypeError, ValueError):
                continue
            if odds <= 1.0:
                continue
            if mid == "S_HAOU":
                split = _HAOU_SPLIT.get(okey or "")
                if not split:
                    continue
                mtype, out = split
                spec = line or ""
                q = OutcomeOdds(outcome_key=out, label=str(key), decimal_odds=odds,
                                bookmaker=BookmakerId.BET9JA, market_id=mid,
                                outcome_id=str(key), fetched_at=fetched_at)
                bkey = (mtype, spec)
                by_board.setdefault(bkey, {})[out] = q
                continue
            pair = _BET9JA_MARKETS.get(mid)
            if not pair:
                continue
            mtype, out_map, spec_key = pair
            out = out_map.get(okey or "")
            if not out:
                continue
            spec = line if spec_key and line else ""
            q = OutcomeOdds(outcome_key=out, label=str(key), decimal_odds=odds,
                            bookmaker=BookmakerId.BET9JA, market_id=mid,
                            outcome_id=str(key), fetched_at=fetched_at)
            by_board.setdefault((mtype, spec), {})[out] = q

        for (mtype, spec), outs in by_board.items():
            specifier: dict[str, str] = {}
            if spec:
                # spec key depends on market type
                spec_key = "total" if mtype in (
                    "total_goals", "home_total_goals", "away_total_goals", "1st_half_total_goals") else ""
                if spec_key:
                    specifier[spec_key] = spec
            board = MarketBoard(
                board_key=market_board_key(mtype, specifier),
                market_type=mtype, specifier=specifier, event=event,
            )
            for okey, q in outs.items():
                board.outcomes.setdefault(okey, {})[BookmakerId.BET9JA] = q
            if len(board.outcomes) >= 2:
                boards.append(board)
        return boards
