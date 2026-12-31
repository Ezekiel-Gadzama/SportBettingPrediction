"""Real-time arbitrage engine.

Unlike the snapshot scanner, this keeps odds streaming continuously per book
(WebSocket where available, fast HTTP polling otherwise) and re-runs arbitrage
detection on every refresh — so an arb is recorded the instant it appears and
its lifetime is tracked at sub-second granularity.
"""
from __future__ import annotations

import json
import logging
import statistics
import threading
import time
from dataclasses import replace
from pathlib import Path

from sportbetting.arbitrage.detector import detect_all
from sportbetting.arbitrage.scheduler import achievable_profit_in_window
from sportbetting.arbitrage.timed_analyzer import TimedSiteSetAnalyzer
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.markets import merge_boards
from sportbetting.core.models import EventRef
from sportbetting.feeds.match_calendar import active_football
from sportbetting.orchestrator import ArbitrageScanner, _fmt_dt, _fmt_sec

log = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parents[1]
MIN_SET_LOG = ROOT / "logs" / "min_book_set.log"
MIN_SET_LATEST = ROOT / "logs" / "min_book_set_latest.txt"
MIN_ARB_DURATION_SEC = 10.0
# Quote-lifetime buckets for qualified (>10s) and scheduled arbs.
# Extra 30min-2h / 2h+ bands keep long-lived live arbs readable.
_DURATION_BUCKETS: tuple[tuple[float | None, float | None, str], ...] = (
    (None, 20.0, "10s-20s"),
    (20.0, 30.0, "20s-30s"),
    (30.0, 60.0, "30s-1min"),
    (60.0, 120.0, "1min-2min"),
    (120.0, 360.0, "2min-6min"),
    (360.0, 900.0, "6min-15min"),
    (900.0, 1800.0, "15min-30min"),
    (1800.0, 7200.0, "30min-2h"),
    (7200.0, None, "2h+"),
)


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
        analyze_every_seconds: float = 900.0,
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
        self.analyze_every_seconds = analyze_every_seconds
        self.max_matches = max_matches
        self._collect_started = time.time()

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
        self._collect_started = time.time()
        self._discover_matches()
        end = time.time() + duration_hours * 3600.0
        last_discover = time.time()
        last_live_write = 0.0
        last_analyze = time.time()
        try:
            while time.time() < end and not self._stop.is_set():
                if time.time() - last_discover >= discover_seconds:
                    self._discover_matches()
                    last_discover = time.time()

                self._detect_and_track()

                if time.time() - last_live_write >= 5.0:
                    self.tracker.write_live(time.time())
                    last_live_write = time.time()

                if (
                    self.analyze_every_seconds > 0
                    and time.time() - last_analyze >= self.analyze_every_seconds
                ):
                    self._recalc_min_book_set()
                    last_analyze = time.time()

                self._stop.wait(self.detect_interval)
        finally:
            self._stop.set()
            self.tracker.write_live(time.time())
            if self.analyze_every_seconds > 0:
                self._recalc_min_book_set()
        count = self.store.count()
        self.store.close()
        return count

    def stop(self) -> None:
        self._stop.set()

    # ------------------------------------------------------------------ #
    # match discovery + streaming
    # ------------------------------------------------------------------ #
    def _discover_matches(self) -> None:
        now = time.time()
        for ev in active_football(hours=24.0, include_live=True):
            existing = self._events.get(ev.sr_match_id)
            if existing is not None:
                merged = replace(
                    existing,
                    is_live=bool(existing.is_live or ev.is_live),
                    start_ts_ms=ev.start_ts_ms or existing.start_ts_ms,
                    played_seconds=(
                        ev.played_seconds
                        if ev.played_seconds is not None
                        else existing.played_seconds
                    ),
                )
                self._events[ev.sr_match_id] = _with_live_status(merged, now)
                continue
            if self.max_matches is not None and len(self._events) >= self.max_matches:
                break
            self._events[ev.sr_match_id] = _with_live_status(ev, now)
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
            event = _with_live_status(event, now)
            self._events[sr_id] = event
            with self._lock:
                per_book = self._boards.get(sr_id, {})
                chunks = [c for c in per_book.values() if c]
            if not chunks:
                continue
            flat: list = []
            for c in chunks:
                flat.extend(c)
            merged = merge_boards(flat)
            opps = [
                replace(o, event=event)
                for o in detect_all(merged.values(), min_profit_pct=self.min_profit_pct)
            ]
            for o in opps:
                key = (o.event.sr_match_id, o.board_key)
                if key not in self.tracker.active:
                    new_opps.append(o)
            all_opps.extend(opps)

        if new_opps:
            self.store.insert_many(new_opps)
            for o in new_opps:
                self.scanner._log_opportunity(o, resolve_urls=False)

        # URL lookup can block on live Line/BetPawa/BetGr8 resolvers and stall detect.
        ended = self.tracker.update(all_opps, now, url_resolver=None)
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
                    detected_at=e.get("first_seen"),
                )
            except Exception:
                pass
        self.tracker.write_durations(ended)

    def _recalc_min_book_set(self) -> None:
        """Recompute the smallest book set for max profit on data since collection start."""
        now = time.time()
        try:
            self.store.stamp_live_durations(self.tracker.active, now)
        except Exception:
            log.exception("could not stamp live arb durations")
        try:
            self.store.mark_live_after_kickoff()
        except Exception:
            log.exception("could not refresh stale is_live tags")
        text = build_min_book_set_report(
            self.store,
            now=now,
            collect_started=self._collect_started,
        )
        log.info("\n%s", text)
        print(text, flush=True)
        append_min_book_set_report(text)


def _event_in_play(event: EventRef, now: float) -> bool:
    """True when the match is in-play: live flag, running clock, or kickoff passed."""
    if event.is_live:
        return True
    if event.played_seconds is not None and event.played_seconds > 0:
        return True
    if event.start_ts_ms is not None and now * 1000.0 >= float(event.start_ts_ms):
        return True
    return False


def _with_live_status(event: EventRef, now: float) -> EventRef:
    if event.is_live or not _event_in_play(event, now):
        return event
    return replace(event, is_live=True)


def _row_was_live(row: dict) -> bool:
    """Live at detection: stored flag, or kickoff already passed."""
    if row.get("is_live"):
        return True
    start_ts_ms = row.get("start_ts_ms")
    detected_at = row.get("detected_at")
    if start_ts_ms is None or detected_at is None:
        return False
    return float(detected_at) * 1000.0 >= float(start_ts_ms)


def _duration_range_lines(
    title: str, items: list[tuple[float, float, bool]],
) -> list[str]:
    """Percent + count per lifetime bucket, with margin and live/prematch split."""
    lines = [title]
    n = len(items)
    if n == 0:
        lines.append("  (none)")
        return lines
    for lo, hi, label in _DURATION_BUCKETS:
        profits: list[float] = []
        live_n = 0
        for duration, profit, was_live in items:
            if lo is not None and duration <= lo:
                continue
            if hi is not None and duration > hi:
                continue
            profits.append(profit)
            if was_live:
                live_n += 1
        count = len(profits)
        pct = int(round(100.0 * count / n))
        noun = "arb" if count == 1 else "arbs"
        line = f"  {pct}% lasted {label} ({count} {noun})"
        if count:
            avg = statistics.mean(profits)
            med = statistics.median(profits)
            pre_n = count - live_n
            live_pct = int(round(100.0 * live_n / count))
            pre_pct = int(round(100.0 * pre_n / count))
            line += (
                f", avg {avg:.1f}%, median {med:.1f}%, "
                f"live {live_pct}% ({live_n}), prematch {pre_pct}% ({pre_n})"
            )
        lines.append(line)
    return lines


def _market_counts(markets) -> dict[str, int]:
    """Count how many arbs used each market type."""
    counts: dict[str, int] = {}
    for raw in markets:
        name = str(raw or "").strip() or "(unknown)"
        counts[name] = counts.get(name, 0) + 1
    return counts


def _format_markets_line(label: str, counts: dict[str, int]) -> str:
    """Most common markets first, with per-market arb counts."""
    if not counts:
        return f"{label} (0): (none)"
    ordered = sorted(counts, key=lambda name: (-counts[name], name))
    parts = ", ".join(f"{name}({counts[name]})" for name in ordered)
    return f"{label} ({len(counts)}): {parts}"


PREMATCH_LEAD_SEC = 3600.0

_SECTION_RULE = "=" * 64
# One blank line between ALL / >60 min / <60 min / LIVE sections.
_SECTION_GAP_LINES = 1
# Five blank lines between each 15-minute MIN BOOK SET recalculation block.
_BLOCK_GAP_LINES = 5


def _kickoff_bucket(row: dict) -> str:
    """Classify an arb by detection time vs kickoff. Unknown kickoff is not guessed."""
    start_ts_ms = row.get("start_ts_ms")
    detected_at = row.get("detected_at")
    if start_ts_ms is None or detected_at is None:
        return "unknown"
    kickoff = float(start_ts_ms) / 1000.0
    detected = float(detected_at)
    if detected >= kickoff:
        return "live"
    if kickoff - detected > PREMATCH_LEAD_SEC:
        return "early"
    return "late"


def _rows_in_bucket(rows: list[dict], bucket: str) -> list[dict]:
    return [r for r in rows if _kickoff_bucket(r) == bucket]


def _section_header(title: str) -> list[str]:
    return [_SECTION_RULE, title, _SECTION_RULE, ""]


def _blank_gap() -> list[str]:
    return [""] * _SECTION_GAP_LINES


def build_min_book_set_report(store, *, now: float, collect_started: float) -> str:
    """Full multi-section min-book-set report for the current store."""
    rows = store.load_rows()
    qualified = store.load_rows(min_duration_sec=MIN_ARB_DURATION_SEC)
    started = min((float(r["detected_at"]) for r in rows), default=collect_started)
    elapsed_h = max((now - started) / 3600.0, 1.0 / 60.0)
    analyzer = TimedSiteSetAnalyzer(store)
    parts = [f"MIN BOOK SET at {_fmt_dt(now)}", ""]
    try:
        parts.extend(_section_header("DEFAULT / ALL ARBS"))
        parts.append(_format_min_book_section(
            analyzer, rows, qualified,
            now=now, elapsed_h=elapsed_h, collected_count=store.count(),
        ))
        parts.extend(_blank_gap())
        parts.extend(_section_header("MORE THAN 60 MINUTES BEFORE KICKOFF"))
        early_rows = _rows_in_bucket(rows, "early")
        early_qual = _rows_in_bucket(qualified, "early")
        parts.append(_format_min_book_section(
            analyzer, early_rows, early_qual,
            now=now, elapsed_h=elapsed_h, collected_count=len(early_rows),
        ))
        parts.extend(_blank_gap())
        parts.extend(_section_header(
            "LESS THAN 60 MINUTES BEFORE KICKOFF (PREMATCH, WITHIN 60 MIN)",
        ))
        late_rows = _rows_in_bucket(rows, "late")
        late_qual = _rows_in_bucket(qualified, "late")
        parts.append(_format_min_book_section(
            analyzer, late_rows, late_qual,
            now=now, elapsed_h=elapsed_h, collected_count=len(late_rows),
        ))
        parts.extend(_blank_gap())
        parts.extend(_section_header("LIVE MATCHES ONLY"))
        live_rows = _rows_in_bucket(rows, "live")
        live_qual = _rows_in_bucket(qualified, "live")
        parts.append(_format_min_book_section(
            analyzer, live_rows, live_qual,
            now=now, elapsed_h=elapsed_h, collected_count=len(live_rows),
        ))
        unknown_rows = _rows_in_bucket(rows, "unknown")
        unknown_qual = _rows_in_bucket(qualified, "unknown")
        parts.extend(_blank_gap())
        parts.append(
            f"Unknown kickoff: {len(unknown_rows)} collected arbs "
            f"({len(unknown_qual)} qualified, lasted > {MIN_ARB_DURATION_SEC:.0f}s). "
            "Kickoff was not stored, so these are excluded from the "
            ">60 min, <60 min, and LIVE sections."
        )
    except Exception as e:
        log.exception("min book set recalc failed")
        return f"MIN BOOK SET recalc failed: {e}"
    return "\n".join(parts)


def _format_min_book_section(
    analyzer: TimedSiteSetAnalyzer,
    rows: list[dict],
    qualified: list[dict],
    *,
    now: float,
    elapsed_h: float,
    collected_count: int,
) -> str:
    unknown_n = sum(1 for r in rows if r.get("duration_sec") is None)
    short_n = sum(
        1 for r in rows
        if r.get("duration_sec") is not None
        and float(r["duration_sec"]) <= MIN_ARB_DURATION_SEC
    )
    opp_ids = frozenset(int(r["id"]) for r in rows)
    rep = analyzer.smallest_set_for_max_profit(
        window_hours=elapsed_h + 0.05,
        window_end=now,
        min_duration_sec=MIN_ARB_DURATION_SEC,
        opp_ids=opp_ids,
    )
    books_seen = sorted({
        b
        for row in qualified
        for b in json.loads(row["books_json"])
    })
    qualified_matches = len({str(r["sr_match_id"]) for r in qualified})
    scheduled = _scheduled_arbs(analyzer, rep, opp_ids=opp_ids)
    scheduled_matches = len({o.sr_match_id for o in scheduled})
    qual_items = [
        (
            float(r["duration_sec"]),
            float(r["profit_pct"]),
            _row_was_live(r),
        )
        for r in qualified
        if r.get("duration_sec") is not None and r.get("profit_pct") is not None
    ]
    item_by_id = {
        int(r["id"]): (
            float(r["duration_sec"]),
            float(r["profit_pct"]),
            _row_was_live(r),
        )
        for r in qualified
        if r.get("duration_sec") is not None and r.get("profit_pct") is not None
    }
    sched_items = [
        item_by_id[o.opp_id] for o in scheduled if o.opp_id in item_by_id
    ]
    qual_markets = _market_counts(
        r.get("market_type") for r in qualified
    )
    return "\n".join([
        f"Collected opportunities: {collected_count}",
        f"Duration filter: lasted more than {MIN_ARB_DURATION_SEC:.0f}s",
        f"Qualified arbs: {len(qualified)} of {len(rows)} "
        f"({short_n} lasted <= {MIN_ARB_DURATION_SEC:.0f}s, "
        f"{unknown_n} unknown duration excluded)",
        f"Unique matches among qualified arbs: {qualified_matches}",
        *_duration_range_lines(
            "Duration ranges (qualified arbs, lasted > 10s):",
            qual_items,
        ),
        f"Books seen in arbs: {', '.join(books_seen) or '(none)'}",
        _format_markets_line(
            "Markets (qualified arbs, lasted > 10s)",
            qual_markets,
        ),
        TimedSiteSetAnalyzer.format_report(rep, scheduled=scheduled),
        f"Unique matches among scheduled arbs: {scheduled_matches}",
        *_duration_range_lines(
            "Duration ranges (scheduled arbs):",
            sched_items,
        ),
        "Why: smallest set whose books cover every leg of the scheduled "
        "profit-maximizing arbs that lasted more than 10 seconds "
        "in the data collected since the wipe. The sequence requires the "
        "next arb to still be available after the previous outcome completes.",
        "Schedule: max-profit one-bankroll sequence; capital locks cannot "
        "overlap; the next arb must still be showing after the previous "
        "outcome completes, or appear later while the bankroll is free.",
    ])


def append_min_book_set_report(text: str) -> None:
    try:
        MIN_SET_LOG.parent.mkdir(parents=True, exist_ok=True)
        block = text.rstrip() + "\n"
        gap = "\n" * _BLOCK_GAP_LINES
        with MIN_SET_LOG.open("a", encoding="utf-8") as fh:
            fh.write(block + gap)
        latest_has_content = (
            MIN_SET_LATEST.exists() and MIN_SET_LATEST.stat().st_size > 0
        )
        with MIN_SET_LATEST.open("a", encoding="utf-8") as fh:
            if latest_has_content:
                fh.write(gap)
            fh.write(block)
    except Exception:
        pass


def _scheduled_arbs(
    analyzer: TimedSiteSetAnalyzer,
    rep,
    opp_ids: frozenset[int] | None = None,
) -> list:
    """Arbs picked by the exact one-bankroll schedule for the profit figure."""
    if not rep.chosen_books:
        return []
    timed = analyzer._load_timed(
        since_ts=rep.window_start,
        min_duration_sec=MIN_ARB_DURATION_SEC,
        opp_ids=opp_ids,
    )
    allowed = frozenset(rep.chosen_books)
    filtered = [
        o for o in timed
        if rep.window_start <= (o.found_at or o.detected_at) <= rep.window_end
        and o.books.issubset(allowed)
    ]
    _, _, chosen = achievable_profit_in_window(
        filtered, rep.window_start, rep.window_end,
    )
    return chosen
