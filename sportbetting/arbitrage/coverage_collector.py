"""Full fixed-outcome coverage across bookmakers + JSON export."""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from sportbetting.arbitrage.board_builder import board_to_nested_dict
from sportbetting.arbitrage.detector import detect_all
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.markets import merge_boards
from sportbetting.core.models import ArbitrageOpportunity, EventRef
from sportbetting.feeds.registry import build_feeds

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT = ROOT / "Database" / "Data" / "arbitrage"


def opportunity_to_json(opp: ArbitrageOpportunity) -> dict[str, Any]:
    row = opp.to_row()
    row["legs"] = json.loads(row.pop("legs_json"))
    row["books"] = json.loads(row.pop("books_json"))
    row["specifier"] = json.loads(row.pop("specifier_json"))
    return row


class CoverageCollector:
    def __init__(self, book_ids: list[BookmakerId] | None = None):
        self.feeds = build_feeds(book_ids)

    def collect_event(
        self,
        event: EventRef,
        *,
        use_websocket: bool = False,
        ws_seconds: float = 15.0,
    ) -> dict[str, Any]:
        """Per-book full fixed-outcome boards + merged cross-book view."""
        ts = time.time()
        per_book: dict[str, Any] = {}
        all_boards = []
        feed_stats = []

        for bid, feed in self.feeds.items():
            cap = feed.capabilities()
            if not cap.has_http_snapshot and not cap.has_websocket_odds:
                feed_stats.append({
                    "book": bid.value,
                    "ok": False,
                    "reason": "no transport",
                    "boards": 0,
                })
                continue
            try:
                if use_websocket and cap.has_websocket_odds:
                    boards = []
                    for batch in feed.stream_market_boards(event, max_seconds=ws_seconds):
                        boards = batch
                    if not boards:
                        boards = feed.fetch_market_boards(event)
                else:
                    boards = feed.fetch_market_boards(event)
                all_boards.extend(boards)
                per_book[bid.value] = {
                    "board_count": len(boards),
                    "boards": [board_to_nested_dict(b) for b in boards],
                }
                feed_stats.append({
                    "book": bid.value,
                    "ok": True,
                    "boards": len(boards),
                    "ws": use_websocket and cap.has_websocket_odds,
                })
            except Exception as e:
                feed_stats.append({
                    "book": bid.value,
                    "ok": False,
                    "error": repr(e)[:240],
                    "boards": 0,
                })

        merged = merge_boards(all_boards)
        merged_json = {
            k: board_to_nested_dict(v) for k, v in merged.items()
        }
        return {
            "collected_at": ts,
            "event": {
                "sr_match_id": event.sr_match_id,
                "home": event.home,
                "away": event.away,
                "league": event.league,
            },
            "feeds": feed_stats,
            "per_book": per_book,
            "merged_boards": merged_json,
            "merged_board_count": len(merged_json),
        }

    def scan_and_export(
        self,
        *,
        events_limit: int = 5,
        min_profit_pct: float = 0.0,
        use_websocket: bool = False,
        out_dir: Path | None = None,
    ) -> Path:
        out_dir = Path(out_dir or DEFAULT_OUT)
        out_dir.mkdir(parents=True, exist_ok=True)

        from sportbetting.feeds.match_calendar import upcoming_football

        targets = upcoming_football(hours=24.0)[:events_limit]
        if not targets:
            events_by_id: dict[str, EventRef] = {}
            for feed in self.feeds.values():
                try:
                    for ev in feed.list_football_events(limit=events_limit * 3):
                        events_by_id.setdefault(ev.sr_match_id, ev)
                except Exception:
                    pass
            targets = list(events_by_id.values())[:events_limit]
        all_coverage: list[dict] = []
        all_opps: list[dict] = []

        for ev in targets:
            cov = self.collect_event(ev, use_websocket=use_websocket)
            all_coverage.append(cov)
            boards = []
            for bid, feed in self.feeds.items():
                try:
                    boards.extend(feed.fetch_market_boards(ev))
                except Exception:
                    pass
            opps = detect_all(merge_boards(boards).values(), min_profit_pct=min_profit_pct)
            all_opps.extend(opportunity_to_json(o) for o in opps)

        stamp = int(time.time())
        opp_path = out_dir / f"opportunities_{stamp}.json"
        cov_path = out_dir / f"coverage_{stamp}.json"
        opp_path.write_text(
            json.dumps({"generated_at": stamp, "opportunities": all_opps}, indent=2),
            encoding="utf-8",
        )
        cov_path.write_text(json.dumps({"generated_at": stamp, "events": all_coverage}, indent=2),
                            encoding="utf-8")
        return opp_path