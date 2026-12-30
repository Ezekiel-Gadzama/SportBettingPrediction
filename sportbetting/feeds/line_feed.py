"""1xBet / MelBet / 22Bet / BetWinner — service-api LineFeed/GetGameZip.

These four brands are mirrors of the same "1x/Line" platform and share the same
**9-digit game id** for a fixture (verified: Coventry–Brentford = ``401236533``
on 1xBet, 22Bet and BetWinner).  ``GetGameZip`` returns a flat outcome list
``Value.E`` where each outcome carries:

    ``T`` = outcome type id,  ``P`` = line parameter (total/handicap),
    ``C`` = decimal coefficient, ``G`` = market group id.

We group the flat outcomes by ``(G, P)`` and map the known fixed-outcome groups
to canonical boards (1X2, double chance, total goals, asian handicap).
"""
from __future__ import annotations

import re
import threading
import time
from typing import Any

from curl_cffi import requests as creq

from sportbetting.core.bookmakers import Bookmaker, BookmakerId
from sportbetting.core.markets import market_board_key
from sportbetting.core.models import EventRef, MarketBoard, OutcomeOdds
from sportbetting.feeds.base import FeedCapabilities, OddsFeed

# --------------------------------------------------------------------------- #
# Group id (G) -> canonical market type, and outcome type (T) -> outcome key.
# --------------------------------------------------------------------------- #
# 1  = match result (1X2)          T: 1=home 2=draw 3=away
# 2  = handicap (2-way asian)      T: 7=home 8=away          P = line (home sign)
# 8  = double chance               T: 4=1X 5=12 6=X2
# 17 = total goals (over/under)    T: 9=over 10=under        P = line
_LINE_MARKETS: dict[int, tuple[str, dict[int, str], str]] = {
    1: ("1x2", {1: "home", 2: "draw", 3: "away"}, ""),
    8: ("double_chance", {4: "1x", 5: "12", 6: "x2"}, ""),
    17: ("total_goals", {9: "over", 10: "under"}, "total"),
    2: ("asian_handicap", {7: "home", 8: "away"}, "hcp"),
    27: ("european_handicap", {424: "home", 425: "draw", 426: "away"}, "hcp"),
    15: ("home_total_goals", {11: "over", 12: "under"}, "total"),
    62: ("away_total_goals", {13: "over", 14: "under"}, "total"),
}


def _slug(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", (name or "").lower()).strip("-")
    return s


def _fmt_line(p: Any) -> str:
    """Format a line parameter the same way UOF specifiers do (2.0 -> '2')."""
    if p is None:
        return ""
    try:
        f = float(p)
    except (TypeError, ValueError):
        return str(p)
    if f == int(f):
        return str(int(f))
    # trim to 2 decimals without trailing zeros
    return ("%g" % round(f, 3))


# --------------------------------------------------------------------------- #
# Shared game-id resolution (cache across the four mirror brands).
# --------------------------------------------------------------------------- #
_GAME_ID_CACHE: dict[tuple[str, str], str | None] = {}

# reliable mirror whose line page is server-rendered with game-id slugs
_FALLBACK_ORIGIN = "https://1xbet.ng"

# live feed per-origin query (parameter order matters for this API)
_LIVE_QUERY: dict[str, str] = {
    "https://1xbet.ng": "cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=412&grMode=4&lng=en&marketType=1&ref=159",
    "https://betwinner.ng": "cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=526&grMode=4&lng=en&marketType=1&ref=152",
    "https://22bet.ng": "cfView=3&countEvents=250&country=132&fcountry=132&gameId={gid}&gr=243&grMode=4&lng=en_GB&ref=151",
    "https://paripesa.ng": "cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=758&grMode=4&lng=en&marketType=1&ref=188",
    "https://melbet.com": "cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=412&grMode=4&lng=en&marketType=1&ref=159",
}
_LIVE_DEFAULT_QUERY = "cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=526&grMode=4&lng=en&marketType=1&ref=152"


def _game_links(html: str) -> list[str]:
    """Return all '/<9digits>-<slug>' links found in server-rendered HTML."""
    return re.findall(r"/(\d{9})-[a-z0-9\-]+", html)


def _slug_match(slug: str, home: str, away: str) -> bool:
    """True when a game slug corresponds to home v away (fuzzy, order/swap aware)."""
    h = _slug(home)
    a = _slug(away)
    hs = h.split("-")[0] if h else ""
    as_ = a.split("-")[0] if a else ""
    s = slug.lower()
    if hs and as_ and hs in s and as_ in s:
        return True
    # longer match: both full slugs present in either order
    if h and a and (h in s or a in s):
        return (h in s and a in s) or (a in s and h in s)
    return False


_LINK_RE = re.compile(
    r"(?:/[a-z]{2})?/?(?:live|line)/football/[0-9]+-[a-z0-9\-]+/(\d{9})-([a-z0-9\-]+)"
)


def _link_entries(html: str) -> list[tuple[str, str, str]]:
    """(gid, path, slug) for game links in a line/live football page."""
    s = html.replace("\\/", "/")
    out: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str]] = set()
    for m in _LINK_RE.finditer(s):
        gid, slug = m.group(1), m.group(2)
        path = m.group(0)
        if not path.startswith("/"):
            path = "/" + path
        key = (gid, path)
        if key in seen:
            continue
        seen.add(key)
        out.append((gid, path, slug))
    return out


def _resolve_on_origin(origin: str, home: str, away: str) -> tuple[str, str] | None:
    hd = {
        "Referer": origin + "/en/line/football",
        "Accept": "text/html,application/xhtml+xml",
    }
    for path in ("/en/line/football", "/line/football", "/en/line"):
        try:
            r = creq.get(origin + path, impersonate="chrome", timeout=12, headers=hd)
            html = r.text
        except Exception:
            continue
        for gid, lpath, slug in _link_entries(html):
            if "/line/" not in lpath:
                continue
            if _slug_match(slug, home, away):
                return gid, lpath
    return None


def _resolve_live_on_origin(origin: str, home: str, away: str) -> tuple[str, str] | None:
    hd = {
        "Referer": origin + "/en/live/football/",
        "Accept": "text/html,application/xhtml+xml",
    }
    for path in ("/en/live/football/", "/live/football/"):
        try:
            r = creq.get(origin + path, impersonate="chrome", timeout=25, headers=hd)
            html = r.text
        except Exception:
            continue
        for gid, lpath, slug in _link_entries(html):
            if "/live/" not in lpath:
                continue
            if _slug_match(slug, home, away):
                return gid, lpath
    return None


_GAME_ID_LOCK = threading.Lock()
_GAME_ID_NEG_AT: dict[tuple[str, str], float] = {}
_GAME_ID_PATH: dict[tuple[str, str], str] = {}
_LIVE_LINK_CACHE: dict[tuple[str, str], tuple[str, str] | None] = {}
_LIVE_LINK_NEG_AT: dict[tuple[str, str], float] = {}
_LIVE_LINK_LOCK = threading.Lock()


def resolve_live_link(home: str, away: str) -> tuple[str, str] | None:
    """(gid, path) for a LIVE fixture, using the live football page (any mirror)."""
    key = (_slug(home), _slug(away))
    with _LIVE_LINK_LOCK:
        if key in _LIVE_LINK_CACHE:
            return _LIVE_LINK_CACHE[key]
        if key in _LIVE_LINK_NEG_AT and time.time() - _LIVE_LINK_NEG_AT[key] < 300:
            return None
        res = None
        for origin in ("https://1xbet.ng", "https://betwinner.ng",
                       "https://22bet.ng", "https://melbet.com"):
            try:
                res = _resolve_live_on_origin(origin, home, away)
            except Exception:
                res = None
            if res:
                break
        _LIVE_LINK_CACHE[key] = res
        if not res:
            _LIVE_LINK_NEG_AT[key] = time.time()
        return res


def resolve_game_id(home: str, away: str) -> str | None:
    """Resolve the shared Line game id for a fixture (any mirror, cached).

    Positive results cache forever; negative results cache for 5 min so a
    transient network failure does not permanently skip a fixture.  The whole
    resolution runs under a lock so the 5 mirror feeds do not fetch the line
    page concurrently for the same fixture.
    """
    key = (_slug(home), _slug(away))
    with _GAME_ID_LOCK:
        if key in _GAME_ID_CACHE:
            return _GAME_ID_CACHE[key]
        if key in _GAME_ID_NEG_AT and time.time() - _GAME_ID_NEG_AT[key] < 300:
            return None
        gid = None
        for origin in ("https://1xbet.ng", "https://betwinner.ng",
                       "https://22bet.ng", "https://melbet.com"):
            try:
                res = _resolve_on_origin(origin, home, away)
            except Exception:
                res = None
            if res:
                gid, lpath = res
                _GAME_ID_PATH[key] = lpath
                break
        _GAME_ID_CACHE[key] = gid
        if not gid:
            _GAME_ID_NEG_AT[key] = time.time()
        return gid


class LineOddsFeed(OddsFeed):
    def __init__(self, bookmaker: Bookmaker, *, site_origin: str):
        self.bookmaker = bookmaker
        self.origin = site_origin.rstrip("/")

    def capabilities(self) -> FeedCapabilities:
        return FeedCapabilities(
            has_http_snapshot=True,
            # siteapi.cvio-digi.com WS is Cloudflare-gated (403 browser-free),
            # so push is unavailable — HTTP polling only (prematch GetGameZip +
            # live service-api main-live-feed).
            has_websocket_odds=False,
            integration="full",
            notes=f"LineFeed GetGameZip @ {self.origin} + live service-api (1X2/DC/totals/handicap)",
        )

    def match_url(self, event: EventRef) -> str | None:
        if event.is_live:
            res = resolve_live_link(event.home, event.away)
            if not res:
                return None
            return self.origin + res[1]
        gid = resolve_game_id(event.home, event.away)
        if not gid:
            return None
        key = (_slug(event.home), _slug(event.away))
        path = _GAME_ID_PATH.get(key)
        if path:
            return self.origin + path
        slug = f"{_slug(event.home)}-{_slug(event.away)}"
        return f"{self.origin}/en/line/football/{gid}-{slug}"

    def _headers(self) -> dict[str, str]:
        return {"Referer": self.origin + "/en/line/football", "Accept": "application/json"}

    def _get_game_zip(self, game_id: str) -> dict:
        for path in ("/service-api/LineFeed/GetGameZip", "/LineFeed/GetGameZip"):
            r = creq.get(
                self.origin + path,
                params={
                    "id": game_id,
                    "lng": "en",
                    "isSubGames": "true",
                    "GroupEvents": "true",
                },
                impersonate="chrome",
                timeout=30,
                headers=self._headers(),
            )
            if r.status_code == 200 and r.headers.get("content-type", "").startswith("application/json"):
                return r.json()
        raise RuntimeError(f"{self.bookmaker.id}: GetGameZip failed (HTTP {getattr(r, 'status_code', '?')})")

    def fetch_market_boards(self, event: EventRef) -> list[MarketBoard]:
        if event.is_live:
            res = resolve_live_link(event.home, event.away)
            if not res:
                raise RuntimeError(
                    f"{self.bookmaker.id}: no live Line game id for {event.home} v {event.away}"
                )
            gid, _path = res
            data = self._get_live_game_events(gid)
            return self._boards_from_live_groups(
                data.get("eventGroups") or [], event, fetched_at=time.time(),
            )
        gid = resolve_game_id(event.home, event.away)
        if not gid:
            raise RuntimeError(
                f"{self.bookmaker.id}: no Line game id for {event.home} v {event.away}"
            )
        data = self._get_game_zip(gid)
        val = data.get("Value") or {}
        return self._boards_from_value(val, event, fetched_at=time.time())

    def _get_live_game_events(self, game_id: str) -> dict:
        q = _LIVE_QUERY.get(self.origin, _LIVE_DEFAULT_QUERY).format(gid=game_id)
        url = self.origin + "/service-api/main-live-feed/v3/gameEvents?" + q
        r = creq.get(
            url,
            impersonate="chrome",
            timeout=25,
            headers={"Referer": self.origin + "/", "Accept": "application/json"},
        )
        if r.status_code != 200:
            raise RuntimeError(f"{self.bookmaker.id}: live feed HTTP {r.status_code}")
        return r.json()

    def _boards_from_live_groups(
        self, groups: list[dict], event: EventRef, *, fetched_at: float,
    ) -> list[MarketBoard]:
        boards: list[MarketBoard] = []

        def mk(mtype: str, specifier: dict, outs: dict[str, float], gid: int) -> MarketBoard:
            b = MarketBoard(
                board_key=market_board_key(mtype, specifier),
                market_type=mtype, specifier=specifier, event=event,
            )
            for okey, odds in outs.items():
                b.outcomes.setdefault(okey, {})[self.bookmaker.id] = OutcomeOdds(
                    outcome_key=okey, label=okey, decimal_odds=odds,
                    bookmaker=self.bookmaker.id, market_id=str(gid),
                    outcome_id=okey, fetched_at=fetched_at,
                )
            return b

        for g in groups:
            try:
                gid = int(g.get("groupId") or 0)
            except (TypeError, ValueError):
                continue
            mapping = _LINE_MARKETS.get(gid)
            if not mapping:
                continue
            mtype, t_to_key, spec_key = mapping
            entries: list[tuple[int, object, float]] = []
            for side in (g.get("events") or []):
                for o in (side or []):
                    if not isinstance(o, dict):
                        continue
                    if o.get("blocked"):
                        continue
                    t = int(o.get("type") or 0)
                    if t_to_key.get(t) is None:
                        continue
                    try:
                        odds = float(o.get("cf"))
                    except (TypeError, ValueError):
                        continue
                    if odds <= 1.0:
                        continue
                    entries.append((t, o.get("parameter"), odds))
            if not entries:
                continue

            if gid == 2:
                # asian handicap: home parameter p pairs with away -p (missing = 0)
                by_line: dict[str, dict[str, float]] = {}
                for t, p, odds in entries:
                    try:
                        pf = float(p) if p is not None else 0.0
                    except (TypeError, ValueError):
                        pf = 0.0
                    if t == 8:
                        pf = -pf
                    by_line.setdefault(_fmt_line(pf), {})[t_to_key[t]] = odds
                for spec, outs in by_line.items():
                    if len(outs) >= 2:
                        boards.append(mk(mtype, {"hcp": spec}, outs, gid))
            elif spec_key:
                by_line2: dict[str, dict[str, float]] = {}
                for t, p, odds in entries:
                    by_line2.setdefault(_fmt_line(p), {})[t_to_key[t]] = odds
                for spec, outs in by_line2.items():
                    if len(outs) >= 2:
                        boards.append(mk(mtype, {spec_key: spec}, outs, gid))
            else:
                outs: dict[str, float] = {}
                for t, _p, odds in entries:
                    outs[t_to_key[t]] = odds
                if len(outs) >= 2:
                    boards.append(mk(mtype, {}, outs, gid))
        return boards

    def _boards_from_value(
        self, val: dict, event: EventRef, *, fetched_at: float,
    ) -> list[MarketBoard]:
        boards: list[MarketBoard] = []
        flat = val.get("E") or []
        # group outcomes by (G, P)
        by_market: dict[tuple[int, str], list[dict]] = {}
        for o in flat:
            g = o.get("G")
            if g is None:
                continue
            spec = _fmt_line(o.get("P"))
            by_market.setdefault((int(g), spec), []).append(o)

        for (g, spec), rows in by_market.items():
            mapping = _LINE_MARKETS.get(g)
            if not mapping:
                continue
            mtype, t_to_key, spec_key = mapping
            specifier: dict[str, str] = {}
            if spec_key and spec:
                specifier[spec_key] = spec
            bkey = market_board_key(mtype, specifier)
            board = MarketBoard(
                board_key=bkey,
                market_type=mtype,
                specifier=specifier,
                event=event,
            )
            for o in rows:
                t = int(o.get("T") or 0)
                okey = t_to_key.get(t)
                if not okey:
                    continue
                try:
                    odds = float(o.get("C"))
                except (TypeError, ValueError):
                    continue
                if odds <= 1.0:
                    continue
                q = OutcomeOdds(
                    outcome_key=okey,
                    label=okey,
                    decimal_odds=odds,
                    bookmaker=self.bookmaker.id,
                    market_id=str(g),
                    outcome_id=str(t),
                    fetched_at=fetched_at,
                )
                board.outcomes.setdefault(okey, {})[self.bookmaker.id] = q
            if len(board.outcomes) >= 2:
                boards.append(board)
        return boards


def line_feed_for(book_id: BookmakerId) -> LineOddsFeed:
    from sportbetting.core.bookmakers import BOOKMAKERS

    origins = {
        BookmakerId.ONEXBET: "https://1xbet.ng",
        BookmakerId.MELBET: "https://melbet.com",
        BookmakerId.TWOBET: "https://22bet.ng",
        BookmakerId.BETWINNER: "https://betwinner.ng",
        BookmakerId.PARIPESA: "https://paripesa.ng",
    }
    return LineOddsFeed(BOOKMAKERS[book_id], site_origin=origins[book_id])
