#!/usr/bin/env python3
"""
Cross-book arbitrage scanner for Nigerian football markets.

Examples
--------
  python run_arbitrage_bot.py scan --limit 15 --min-profit 0.2
  python run_arbitrage_bot.py analyze --greedy --max-books 5
  python run_arbitrage_bot.py status
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from sportbetting.arbitrage.analyzer import SiteSetAnalyzer
from sportbetting.arbitrage.store import OpportunityStore
from sportbetting.core.bookmakers import BookmakerId, BOOKMAKERS
from sportbetting.orchestrator import ArbitrageScanner
from sportbetting.feeds.registry import build_feeds
from sportbetting.streaming import RealTimeArbEngine


def _setup_log(verbose: bool):
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    log_dir = ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    try:
        handlers.append(logging.FileHandler(log_dir / "arbitrage.log", encoding="utf-8"))
    except Exception:
        pass
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=handlers,
    )


def cmd_status(_args):
    from sportbetting.feeds.match_calendar import active_football

    cal = active_football(hours=24)
    print(f"Calendar (live+upcoming 24h): {len(cal)} fixtures\n")
    feeds = build_feeds()
    rows = []
    for bid, feed in feeds.items():
        cap = feed.capabilities()
        rows.append({
            "book": BOOKMAKERS[bid].display_name,
            "id": bid.value,
            "integration": getattr(cap, "integration", "n/a"),
            "ws": cap.has_websocket_odds,
            "http": cap.has_http_snapshot,
            "login": cap.needs_login,
            "notes": cap.notes[:120],
        })
    print(json.dumps(rows, indent=2))
    need_login = [BOOKMAKERS[b].display_name for b, f in feeds.items()
                  if f.capabilities().needs_login]
    if need_login:
        print("\nLogin likely required for odds:", ", ".join(need_login))


def cmd_test_ws(args):
    from sportbetting.feeds.discovery.test_transports import test_all

    books = None
    if args.books:
        books = [BookmakerId(x.strip().lower()) for x in args.books.split(",")]
    rows = test_all(
        sample_match_id=args.match or None,
        books=books,
        ws_seconds=args.ws_seconds,
    )
    print(json.dumps([r.__dict__ for r in rows], indent=2))


def cmd_collect(args):
    from sportbetting.arbitrage.coverage_collector import CoverageCollector

    books = None
    if args.books:
        books = [BookmakerId(x.strip().lower()) for x in args.books.split(",")]
    coll = CoverageCollector(book_ids=books)
    path = coll.scan_and_export(
        events_limit=args.limit,
        min_profit_pct=args.min_profit,
        use_websocket=args.websocket,
    )
    print(f"Wrote {path}")
    cov = path.with_name(path.name.replace("opportunities_", "coverage_"))
    if cov.exists():
        print(f"Coverage snapshot: {cov}")


def cmd_scan(args):
    books = None
    if args.books:
        books = [BookmakerId(x.strip().lower()) for x in args.books.split(",")]
    scanner = ArbitrageScanner(
        book_ids=books,
        min_profit_pct=args.min_profit,
    )
    opps = scanner.scan_upcoming_once(
        hours=args.hours,
        max_matches=args.limit,
    )
    out_json = ROOT / "Database" / "Data" / "arbitrage" / "opportunities_latest.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    from sportbetting.arbitrage.coverage_collector import opportunity_to_json

    out_json.write_text(
        json.dumps(
            {"opportunities": [opportunity_to_json(o) for o in opps]},
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"Found {len(opps)} opportunities (stored cumulative: {scanner.store.count()})")
    print(f"JSON: {out_json}")
    for o in sorted(opps, key=lambda x: -x.profit_pct)[:20]:
        books_s = ", ".join(sorted(b.value for b in o.books_involved))
        print(
            f"  {o.profit_pct:.2f}%  {o.event.home} v {o.event.away}  "
            f"{o.market_type} [{o.board_key}]  books={books_s}"
        )
    scanner.store.close()


def cmd_analyze(args):
    store = OpportunityStore()
    if args.scheduled and not args.naive:
        from sportbetting.arbitrage.timed_analyzer import TimedSiteSetAnalyzer

        tan = TimedSiteSetAnalyzer(store)
        rep = tan.best_books_scheduled(
            max_books=args.max_books,
            window_hours=args.window_hours,
            exhaustive=args.exhaustive,
            min_duration_sec=args.min_duration,
        )
        print(TimedSiteSetAnalyzer.format_report(rep))
    else:
        an = SiteSetAnalyzer(store)
        if args.exhaustive:
            rep = an.exhaustive_best_subset(max_books=args.max_books)
        else:
            rep = an.greedy_minimum_set(max_books=args.max_books)
        print(SiteSetAnalyzer.format_report(rep))
    store.close()


def cmd_watch(args):
    books = None
    if args.books:
        books = [BookmakerId(x.strip().lower()) for x in args.books.split(",")]
    scanner = ArbitrageScanner(book_ids=books, min_profit_pct=args.min_profit)
    n = scanner.watch(
        duration_hours=args.duration_hours,
        poll_seconds=args.poll_seconds,
        upcoming_hours=args.hours,
        max_matches_per_poll=args.limit,
    )
    print(f"Watch finished: {n} opportunities recorded (store total {scanner.store.count()})")
    scanner.store.close()


def cmd_stream(args):
    books = None
    if args.books:
        books = [BookmakerId(x.strip().lower()) for x in args.books.split(",")]
    engine = RealTimeArbEngine(
        book_ids=books,
        min_profit_pct=args.min_profit,
        http_poll_seconds=args.http_poll,
        ws_seconds=args.ws_seconds,
        detect_interval=args.detect_interval,
        analyze_every_seconds=args.analyze_every,
    )
    n = engine.run(
        duration_hours=args.duration_hours,
        discover_seconds=args.discover_seconds,
    )
    print(f"Stream finished: {n} opportunities recorded")


def main():
    ap = argparse.ArgumentParser(description="Multi-book arbitrage bot")
    ap.add_argument("-v", "--verbose", action="store_true")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_st = sub.add_parser("status", help="Feed capabilities per bookmaker")
    p_st.set_defaults(func=cmd_status)

    p_sc = sub.add_parser("scan", help="Scan all upcoming matches in time window")
    p_sc.add_argument("--hours", type=float, default=24.0, help="upcoming window (default 24h)")
    p_sc.add_argument("--limit", type=int, default=None, help="cap matches (default: all in window)")
    p_sc.add_argument("--min-profit", type=float, default=0.1, help="min margin %%")
    p_sc.add_argument("--books", type=str, default="", help="comma book ids, default all")
    p_sc.set_defaults(func=cmd_scan)

    p_wh = sub.add_parser("watch", help="Poll for arbs over many hours (e.g. 24–72h)")
    p_wh.add_argument("--duration-hours", type=float, default=24.0)
    p_wh.add_argument("--hours", type=float, default=24.0, help="rolling upcoming window")
    p_wh.add_argument("--poll-seconds", type=float, default=120.0)
    p_wh.add_argument("--limit", type=int, default=None, help="max matches per poll")
    p_wh.add_argument("--min-profit", type=float, default=0.1)
    p_wh.add_argument("--books", type=str, default="")
    p_wh.set_defaults(func=cmd_watch)

    p_st = sub.add_parser("stream", help="Real-time: stream odds via WS and detect arbs on every update")
    p_st.add_argument("--duration-hours", type=float, default=24.0)
    p_st.add_argument("--discover-seconds", type=float, default=180.0, help="how often to refresh the match list")
    p_st.add_argument("--http-poll", type=float, default=8.0, help="poll interval (s) for books without WS")
    p_st.add_argument("--ws-seconds", type=float, default=30.0, help="WS reconnect window (s)")
    p_st.add_argument("--detect-interval", type=float, default=1.0, help="re-detect arbs every N seconds")
    p_st.add_argument("--min-profit", type=float, default=0.1)
    p_st.add_argument("--books", type=str, default="")
    p_st.add_argument("--analyze-every", type=float, default=900.0,
                      help="recompute minimum book set every N seconds (default 15 min)")
    p_st.set_defaults(func=cmd_stream)

    p_tw = sub.add_parser("test-ws", help="Smoke-test HTTP + websocket per book")
    p_tw.add_argument("--match", type=str, default="", help="sr match id")
    p_tw.add_argument("--books", type=str, default="sportybet,msport,mozzartbet")
    p_tw.add_argument("--ws-seconds", type=float, default=12.0)
    p_tw.set_defaults(func=cmd_test_ws)

    p_co = sub.add_parser("collect", help="Full coverage + opportunities JSON")
    p_co.add_argument("--limit", type=int, default=3)
    p_co.add_argument("--min-profit", type=float, default=0.0)
    p_co.add_argument("--websocket", action="store_true", help="also try WS refresh")
    p_co.add_argument("--books", type=str, default="")
    p_co.set_defaults(func=cmd_collect)

    p_an = sub.add_parser("analyze", help="Best book set from stored history")
    p_an.add_argument("--max-books", type=int, default=5)
    p_an.add_argument("--window-hours", type=float, default=24.0,
                      help="analyze last N hours of data (24, 72, ...)")
    p_an.add_argument("--min-duration", type=float, default=10.0,
                      help="ignore arbs that lasted this many seconds or less")
    p_an.add_argument("--scheduled", action="store_true", default=True,
                      help="respect market lock-up and one bankroll (default)")
    p_an.add_argument("--naive", action="store_true", help="old sum-all-profits model")
    p_an.add_argument("--exhaustive", action="store_true", help="small brute-force subsets")
    p_an.set_defaults(func=cmd_analyze)

    args = ap.parse_args()
    _setup_log(args.verbose)
    args.func(args)


if __name__ == "__main__":
    main()