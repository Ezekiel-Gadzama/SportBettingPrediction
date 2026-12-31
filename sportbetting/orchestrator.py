"""Cross-book scan: SportyBet calendar, odds from every book, arb across any combination."""
from __future__ import annotations

import concurrent.futures
import json
import logging
import time
from pathlib import Path

from sportbetting.arbitrage.detector import detect_all
from sportbetting.arbitrage.store import OpportunityStore
from sportbetting.arbitrage.tracker import ArbTracker
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.markets import merge_boards
from sportbetting.core.models import EventRef, MarketBoard
from sportbetting.feeds.match_calendar import active_football
from sportbetting.feeds.registry import build_feeds

log = logging.getLogger(__name__)

_OPP_JSONL = Path(__file__).resolve().parents[1] / "logs" / "opportunities.jsonl"


def _fmt_sec(sec: float) -> str:
    sec = max(0, int(sec))
    if sec < 60:
        return f"{sec}s"
    m, s = divmod(sec, 60)
    if m < 60:
        return f"{m}m{s:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m"


def _fmt_dt(ts: float | None) -> str:
    if not ts:
        return "-"
    import time as _t
    return _t.strftime("%Y-%m-%d %H:%M:%S", _t.localtime(float(ts)))


# Match-page links for books that don't expose a clean deep-link URL.
# Most of these are SPAs where the match URL is a client-side route, so we link
# to the book's live/football page (always resolves) rather than a fabricated id.
# The Line family has a real deep link and overrides this via OddsFeed.match_url().
_GENERIC_MATCH_URL = {
    "sportybet": "https://www.sportybet.com/ng/sport/football/live",
    "msport": "https://www.msport.com/ng/sport/football/live",
    "betano": "https://www.betano.ng/live/football/",
    "bet9ja": "https://sports.bet9ja.com/liveCompetitions",
    "betking": "https://betking.com/",
    "betpawa": "https://betpawa.ng/",
    "betway": "https://www.betway.com.ng/live/soccer",
    "fortebet": "https://www.fortebet.ng/live/preview",
    "nairabet": "https://www.nairabet.com/",
    "accessbet": "https://www.accessbet.com/",
}


class ArbitrageScanner:
    """
    SportyBet lists *which* matches to check (24h upcoming). Other books may use
    the same Sportradar id (UOF stack) or their own id — feeds resolve via
    ``event_resolver`` (sr id first, then fuzzy team names ± kickoff). All
    merged boards use the calendar ``EventRef``. Arbs use the best prices across
    **any** subset of books — SportyBet is not required on each opportunity.
    """

    def __init__(
        self,
        book_ids: list[BookmakerId] | None = None,
        store: OpportunityStore | None = None,
        min_profit_pct: float = 0.1,
    ):
        self.feeds = build_feeds(book_ids)
        self.store = store or OpportunityStore()
        self.min_profit_pct = min_profit_pct
        self.tracker = ArbTracker()
        # per-book catalog: book -> set of sr ids it currently offers.
        # Empty/missing entry means "unknown" -> query anyway.
        self._book_events: dict[BookmakerId, set[str]] = {}
        self._catalog_at: float = 0.0

    def _build_catalog(self) -> None:
        """Refresh each book's offered match list (every 5 min)."""
        now = time.time()
        if self._catalog_at and now - self._catalog_at < 300:
            return
        self._book_events = {}
        for bid, feed in self.feeds.items():
            try:
                self._book_events[bid] = feed.offered_event_ids()
            except Exception:
                self._book_events[bid] = set()
        self._catalog_at = now

    def upcoming_events_24h(self, *, hours: float = 24.0) -> list[EventRef]:
        return active_football(hours=hours, include_live=True)

    def _feed_boards(self, feed, event: EventRef, *, use_ws: bool = True) -> list[MarketBoard]:
        """One odds snapshot for a feed: WebSocket first, HTTP fallback.

        Takes the first non-empty batch from the WS stream (the initial snapshot
        is yielded immediately by WS feeds), so it does not block for the full
        stream window during a scan.
        """
        caps = feed.capabilities()
        if use_ws and caps.has_websocket_odds:
            try:
                for batch in feed.stream_market_boards(event, max_seconds=3.0):
                    if batch:
                        return batch
            except Exception as e:
                log.debug("%s ws failed, http fallback: %s", feed.bookmaker.id.value, str(e)[:100])
        return feed.fetch_market_boards(event)

    def _match_url(self, bookmaker: BookmakerId, event: EventRef) -> str | None:
        feed = self.feeds.get(bookmaker)
        if feed is not None:
            try:
                url = feed.match_url(event)
                if url:
                    return url
            except Exception:
                pass
        tmpl = _GENERIC_MATCH_URL.get(bookmaker.value)
        if tmpl:
            return tmpl.format(sr_id=event.sr_match_id, home=event.home, away=event.away)
        return None

    def _log_opportunity(self, o, *, resolve_urls: bool = True) -> None:
        """Full human-readable representation, written to the log + JSONL."""
        books = ", ".join(sorted(b.value for b in o.books_involved))
        legs = "\n".join(
            f"      {leg.bookmaker.value:14s} {leg.outcome_label:24s} @ {leg.decimal_odds:.3f}"
            f"  {(self._match_url(leg.bookmaker, o.event) if resolve_urls else '') or ''}"
            for leg in o.legs
        )
        live = "LIVE" if o.event.is_live else "PREMATCH"
        detail = (
            f"ARB {o.profit_pct:+.2f}% [{live}] {o.event.home} v {o.event.away}\n"
            f"    market={o.market_type} {json.dumps(o.specifier, sort_keys=True)} "
            f"implied_sum={o.implied_sum:.4f}\n"
            f"    books={books}\n{legs}"
        )
        log.info(detail)
        try:
            _OPP_JSONL.parent.mkdir(parents=True, exist_ok=True)
            with _OPP_JSONL.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({
                    "detected_at": o.detected_at,
                    "is_live": o.event.is_live,
                    "sr_match_id": o.event.sr_match_id,
                    "match": f"{o.event.home} v {o.event.away}",
                    "market_type": o.market_type,
                    "specifier": o.specifier,
                    "profit_pct": o.profit_pct,
                    "implied_sum": o.implied_sum,
                    "books": sorted(b.value for b in o.books_involved),
                    "legs": [
                        {"book": leg.bookmaker.value, "outcome": leg.outcome_label,
                         "odds": leg.decimal_odds,
                         "url": (self._match_url(leg.bookmaker, o.event) if resolve_urls else None)}
                        for leg in o.legs
                    ],
                }, sort_keys=True) + "\n")
        except Exception as e:
            log.warning("could not write opportunities.jsonl: %s", e)

    def scan_event_http(self, event: EventRef, *, use_ws: bool = True) -> list:
        """Fetch odds from the books that actually carry this match, in small
        parallel batches, then detect arbs across **any** book combination.

        Catalog: a book is skipped for a match only when the book reported its
        match list and this ``sr_match_id`` is not in it.
        """
        self._build_catalog()

        def fetch_one(item):
            bid, feed = item
            caps = feed.capabilities()
            if not caps.has_http_snapshot and caps.integration == "none":
                return []
            known = self._book_events.get(bid)
            if known and event.sr_match_id not in known:
                return []
            last_err = None
            for attempt in range(3):
                try:
                    chunk = self._feed_boards(feed, event, use_ws=use_ws)
                    log.info("%s: %d boards for %s", bid.value, len(chunk), event.sr_match_id)
                    return chunk
                except Exception as e:
                    last_err = e
                    if attempt < 2:
                        time.sleep(0.8 * (attempt + 1))
            log.warning("%s skip %s: %s", bid.value, event.sr_match_id, str(last_err)[:120])
            return []

        boards: list[MarketBoard] = []
        items = list(self.feeds.items())
        # fetch in batches of 5 to avoid overwhelming the network, but merge
        # everything together so arb detection still compares across all books.
        for i in range(0, len(items), 5):
            batch = items[i:i + 5]
            with concurrent.futures.ThreadPoolExecutor(max_workers=len(batch)) as ex:
                for chunk in ex.map(fetch_one, batch):
                    boards.extend(chunk)
            time.sleep(0.4)
        merged = merge_boards(boards)
        opps = detect_all(merged.values(), min_profit_pct=self.min_profit_pct)
        if opps:
            self.store.insert_many(opps)
            for o in opps:
                self._log_opportunity(o)
        return opps

    def scan_upcoming_once(
        self,
        *,
        hours: float = 24.0,
        max_matches: int | None = None,
        pause_between: float = 2.5,
    ) -> list:
        targets = self.upcoming_events_24h(hours=hours)
        if max_matches is not None:
            targets = targets[:max_matches]
        log.info("calendar: %d matches (SportyBet %.0fh), odds books: %s",
                 len(targets), hours, ",".join(b.value for b in self.feeds))
        all_opps = []
        for i, ev in enumerate(targets):
            log.info("SCAN [%d/%d] %s v %s (%s)", i + 1, len(targets),
                     ev.home, ev.away, "LIVE" if ev.is_live else "prematch")
            all_opps.extend(self.scan_event_http(ev))
            if pause_between and i + 1 < len(targets):
                time.sleep(pause_between)

        # --- arb lifetime tracking -------------------------------------------
        ended = self.tracker.update(all_opps, time.time(), url_resolver=self._match_url)
        for e in ended:
            log.info(
                "ARB ENDED after %s: %s v %s [%s] (max %+.2f%%)  first_seen=%s  ended=%s",
                _fmt_sec(e["duration_sec"]), e.get("home"), e.get("away"),
                e.get("board_key"), e.get("max_profit", 0.0),
                _fmt_dt(e.get("first_seen")), _fmt_dt(e.get("ended_at")),
            )
            # record observed lifetime in the store so the analysis can filter
            try:
                self.store.update_duration(
                    str(e.get("sr_match_id")), str(e.get("board_key")),
                    float(e.get("duration_sec", 0.0)),
                    detected_at=e.get("first_seen"),
                )
            except Exception as ex:
                log.debug("could not update duration: %s", ex)
        self.tracker.write_durations(ended)
        self.tracker.write_live(time.time())
        return all_opps

    def watch(
        self,
        *,
        duration_hours: float = 24.0,
        poll_seconds: float = 120.0,
        upcoming_hours: float = 24.0,
        max_matches_per_poll: int | None = None,
    ) -> int:
        end = time.time() + duration_hours * 3600.0
        total = 0
        while time.time() < end:
            opps = self.scan_upcoming_once(
                hours=upcoming_hours,
                max_matches=max_matches_per_poll,
                pause_between=2.5,
            )
            total += len(opps)
            log.info(
                "watch poll: %d new arbs (session %d, store %d)",
                len(opps), total, self.store.count(),
            )
            sleep_for = min(poll_seconds, max(0.0, end - time.time()))
            if sleep_for > 0:
                time.sleep(sleep_for)
        return total

    def login_required_books(self) -> list[BookmakerId]:
        return [bid for bid, feed in self.feeds.items() if feed.capabilities().needs_login]