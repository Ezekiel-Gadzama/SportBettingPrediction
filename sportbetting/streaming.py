"""Real-time arbitrage engine.

Unlike the snapshot scanner, this keeps odds streaming continuously per book
(WebSocket where available, fast HTTP polling otherwise) and re-runs arbitrage
detection on every refresh — so an arb is recorded the instant it appears and
its lifetime is tracked at sub-second granularity.
"""
from __future__ import annotations

import logging
import threading
import time

from sportbetting.arbitrage.detector import detect_all
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.markets import merge_boards
from sportbetting.core.models import EventRef
from sportbetting.feeds.match_calendar import active_football
from sportbetting.orchestrator import ArbitrageScanner, _fmt_dt, _fmt_sec

log = logging.getLogger(__name__)


class RealTimeArbEngine:
    """Stream odds for every discovered match and detect arbs on each update."""

    def __init__(
        self,
        book_ids: list[BookmakerId] | None = None,
        *,
        min_profit_pct: float = 0.1,
        http_poll_seconds: float = 8.0,
        ws_seconds: float = 30.0,
        detect_interval: float = 1.0,
        max_matches: int | None = 20,
    ):
        # reuse the scanner's store, tracker, match_url + logging helpers
        self.scanner = ArbitrageScanner(book_ids=book_ids, min_profit_pct=min_profit_pct)
        self.feeds = self.scanner.feeds
        self.store = self.scanner.store
        self.tracker = self.scanner.tracker
        self.min_profit_pct = min_profit_pct

        self.http_poll_seconds = http_poll_seconds
        self.ws_seconds = ws_seconds
        self.detect_interval = detect_interval

        self._events: dict[str, EventRef] = {}
        self._boards: dict[str, dict[BookmakerId, list]] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._streamed: set[tuple[str, BookmakerId]] = set()

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #
    def run(self, *, duration_hours: float, discover_seconds: float = 180.0) -> int:
        log.info("real-time arb engine: %d books, WS stream + %.0fs HTTP poll, "
                 "detect every %.1fs", len(self.feeds), self.http_poll_seconds,
                 self.detect_interval)
        self._discover_matches()
        end = time.time() + duration_hours * 3600.0
        last_discover = time.time()
        last_live_write = 0.0
        try:
            while time.time() < end and not self._stop.is_set():
                if time.time() - last_discover >= discover_seconds:
                    self._discover_matches()
                    last_discover = time.time()

                self._detect_and_track()

                if time.time() - last_live_write >= 5.0:
                    self.tracker.write_live(time.time())
                    last_live_write = time.time()

                self._stop.wait(self.detect_interval)
        finally:
            self._stop.set()
            self.tracker.write_live(time.time())
        count = self.store.count()
        self.store.close()
        return count

    def stop(self) -> None:
        self._stop.set()

    # ------------------------------------------------------------------ #
    # match discovery + streaming
    # ------------------------------------------------------------------ #
    def _discover_matches(self) -> None:
        for ev in active_football(hours=24.0, include_live=True):
            if ev.sr_match_id in self._events:
                continue
            self._events[ev.sr_match_id] = ev
            self._boards[ev.sr_match_id] = {}
            self._start_match_streams(ev)
        log.info("discovered %d matches streaming", len(self._events))

    def _start_match_streams(self, event: EventRef) -> None:
        for bid, feed in self.feeds.items():
            key = (event.sr_match_id, bid)
            if key in self._streamed:
                continue
            self._streamed.add(key)
            t = threading.Thread(
                target=self._stream_one, args=(event, bid, feed),
                name=f"stream-{bid.value}-{event.sr_match_id}", daemon=True,
            )
            t.start()

    def _stream_one(self, event: EventRef, bid: BookmakerId, feed) -> None:
        caps = feed.capabilities()
        if caps.has_websocket_odds:
            self._stream_ws(event, bid, feed)
        else:
            self._stream_http(event, bid, feed)

    def _stream_ws(self, event: EventRef, bid: BookmakerId, feed) -> None:
        while not self._stop.is_set():
            try:
                for batch in feed.stream_market_boards(event, max_seconds=self.ws_seconds):
                    if self._stop.is_set():
                        return
                    if batch:
                        self._put(event, bid, batch)
            except Exception as e:
                log.debug("%s ws stream error %s: %s", bid.value, event.sr_match_id, str(e)[:80])
            self._stop.wait(2.0)  # brief pause before reconnect

    def _stream_http(self, event: EventRef, bid: BookmakerId, feed) -> None:
        while not self._stop.is_set():
            try:
                batch = feed.fetch_market_boards(event)
                self._put(event, bid, batch)
            except Exception as e:
                self._put(event, bid, [])
                log.debug("%s http poll error %s: %s", bid.value, event.sr_match_id, str(e)[:80])
            self._stop.wait(self.http_poll_seconds)

    def _put(self, event: EventRef, bid: BookmakerId, batch: list) -> None:
        with self._lock:
            self._boards[event.sr_match_id][bid] = batch

    # ------------------------------------------------------------------ #
    # detection
    # ------------------------------------------------------------------ #
    def _detect_and_track(self) -> None:
        now = time.time()
        all_opps = []
        new_opps = []
        for sr_id, event in list(self._events.items()):
            with self._lock:
                per_book = self._boards.get(sr_id, {})
                chunks = [c for c in per_book.values() if c]
            if not chunks:
                continue
            flat: list = []
            for c in chunks:
                flat.extend(c)
            merged = merge_boards(flat)
            opps = detect_all(merged.values(), min_profit_pct=self.min_profit_pct)
            for o in opps:
                key = (o.event.sr_match_id, o.board_key)
                if key not in self.tracker.active:
                    new_opps.append(o)
            all_opps.extend(opps)

        if new_opps:
            self.store.insert_many(new_opps)
            for o in new_opps:
                self.scanner._log_opportunity(o)

        ended = self.tracker.update(all_opps, now, url_resolver=self.scanner._match_url)
        for e in ended:
            log.info(
                "ARB ENDED after %s: %s v %s [%s] (max %+.2f%%)  first_seen=%s  ended=%s",
                _fmt_sec(e["duration_sec"]), e.get("home"), e.get("away"),
                e.get("board_key"), e.get("max_profit", 0.0),
                _fmt_dt(e.get("first_seen")), _fmt_dt(e.get("ended_at")),
            )
            try:
                self.store.update_duration(
                    str(e.get("sr_match_id")), str(e.get("board_key")),
                    float(e.get("duration_sec", 0.0)),
                )
            except Exception:
                pass
        self.tracker.write_durations(ended)
