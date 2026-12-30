"""MozzartBet NG — liveroom grouped snapshot with full market odds."""
from __future__ import annotations

import re
import time
from typing import Any

from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

# Mozzart gameId -> UOF-style market id where we have a mapping
_MOZZART_FR = "50415240081"  # placeholder; we map by game name


def _mozzart_market_type(name: str, short: str) -> str | None:
    n = (name or "").lower()
    if "final result" in n or short in ("fr", "1"):
        return "1x2"
    if "double chance" in n:
        return "double_chance"
    if "home" in n or "away" in n:
        if "over" in n or "under" in n or "o/u" in n:
            return None
    if "total goals" in n or (n.startswith("over/under") or " over/under" in n):
        return "total_goals"
    if "both teams" in n or "gg" in n:
        return "both_teams_score"
    if "draw no bet" in n:
        return "draw_no_bet"
    if "handicap" in n:
        return "european_handicap"
    return None


def _parse_line(special_value: str) -> dict[str, str]:
    sv = (special_value or "").strip()
    if sv in ("", "-1", "NO_SPECIAL"):
        return {}
    try:
        float(sv)
        return {"total": sv}
    except ValueError:
        return {"line": sv}


def _outcome_key(short_name: str, code: int | None, name: str) -> str | None:
    s = (short_name or "").strip().upper()
    if s in ("1", "HOME"):
        return "home"
    if s in ("X", "DRAW"):
        return "draw"
    if s in ("2", "AWAY"):
        return "away"
    if s in ("1X",):
        return "1x"
    if s in ("X2",):
        return "x2"
    if s in ("12",):
        return "12"
    nm = (name or "").lower()
    if "over" in nm:
        return "over"
    if "under" in nm:
        return "under"
    if nm in ("yes", "no"):
        return nm
    return re.sub(r"[^a-z0-9/+.-]+", "_", (short_name or name or "").lower()) or None


class MozzartOddsFeed(OddsFeed):
    def __init__(self):
        from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId

        self.bookmaker = BOOKMAKERS[BookmakerId.MOZZARTBET]

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_websocket_odds=True,
            has_http_snapshot=True,
            integration="partial",
            notes="Mozzart liveroom GROUP snapshot; live fixtures only for sr id match.",
        )

    def list_football_events(self, *, limit: int = 50) -> list[EventRef]:
        from Database.Get_data.sportybet_api import mozzart_api

        grouped = mozzart_api.snapshot_football(timeout=12.0)
        out: list[EventRef] = []
        for mid, m in grouped.items():
            if not isinstance(m, dict):
                continue
            gsg = m.get("groupOfSuperGames") or {}
            if not gsg:
                continue
            home = m.get("home") or ""
            away = m.get("visitor") or m.get("away") or ""
            if not home or not away:
                continue
            sr = str(mid)
            for fld in ("betradarId", "brMatchId"):
                if m.get(fld):
                    sr = str(m[fld]).split(":")[-1]
                    break
            out.append(EventRef.from_sr_event_id(sr, str(home), str(away)))
            if len(out) >= limit:
                break
        return out

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        from Database.Get_data.sportybet_api import mozzart_api

        now = time.time()
        grouped = mozzart_api.snapshot_football(timeout=12.0)
        match = None
        mid = event.sr_match_id
        for k, m in grouped.items():
            if str(k) == mid:
                match = m
                break
        if match is None:
            match = mozzart_api.find_betradar_match(mid)
        if not isinstance(match, dict):
            raise RuntimeError(f"mozzartbet: no live liveroom match for sr {mid}")
        boards = self._boards_from_match(match, event, fetched_at=now)
        if not boards:
            raise RuntimeError(f"mozzartbet: no parseable markets for {mid}")
        return boards

    def _boards_from_match(
        self, match: dict[str, Any], event: EventRef, *, fetched_at: float,
    ) -> list[MarketBoard]:
        boards: list[MarketBoard] = []
        super_games = match.get("groupOfSuperGames") or {}
        if not isinstance(super_games, dict):
            return boards
        for _rank, games in super_games.items():
            if not isinstance(games, list):
                continue
            for game in games:
                if not isinstance(game, dict):
                    continue
                mtype = _mozzart_market_type(
                    game.get("name") or "", str(game.get("shortName") or ""),
                )
                if not mtype:
                    continue
                spec = _parse_line(str(game.get("specialValue") or ""))
                bkey = market_board_key(mtype, spec)
                board = MarketBoard(
                    board_key=bkey,
                    market_type=mtype,
                    specifier=spec,
                    event=event,
                )
                for sg in game.get("subgames") or []:
                    if not isinstance(sg, dict):
                        continue
                    if not sg.get("active", True):
                        continue
                    try:
                        odds = float(str(sg.get("value") or "").replace(",", "."))
                    except (TypeError, ValueError):
                        continue
                    if odds <= 1.0:
                        continue
                    okey = _outcome_key(
                        str(sg.get("shortName") or ""),
                        sg.get("code"),
                        str(sg.get("name") or ""),
                    )
                    if not okey:
                        continue
                    q = OutcomeOdds(
                        outcome_key=okey,
                        label=str(sg.get("name") or sg.get("desc") or okey),
                        decimal_odds=odds,
                        bookmaker=BookmakerId.MOZZARTBET,
                        market_id=str(game.get("id") or game.get("gameId") or ""),
                        outcome_id=str(sg.get("subgameId") or sg.get("code") or ""),
                        fetched_at=fetched_at,
                    )
                    board.outcomes.setdefault(okey, {})[BookmakerId.MOZZARTBET] = q
                if len(board.outcomes) >= 2:
                    boards.append(board)
        return boards