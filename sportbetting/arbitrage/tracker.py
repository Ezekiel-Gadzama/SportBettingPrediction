"""Track how long each arbitrage opportunity survives across scan polls.

Persists active arbs so separate ``scan`` runs (or ``watch`` polls) accumulate
first-seen / last-seen timestamps.  When an arb disappears, its total lifetime
is logged to ``arb_durations.jsonl``; the current active set (with age) is
written to ``arb_live.log`` after every poll.
"""
from __future__ import annotations

import json
import time
from pathlib import Path

from sportbetting.core.models import ArbitrageOpportunity

ROOT = Path(__file__).resolve().parents[2]
LOGS = ROOT / "logs"
TRACKER_FILE = LOGS / "arb_tracker.json"
LIVE_LOG = LOGS / "arb_live.log"
DURATIONS_JSONL = LOGS / "arb_durations.jsonl"


class ArbTracker:
    def __init__(self, path: Path | None = None):
        self.path = path or TRACKER_FILE
        self.active: dict[tuple[str, str], dict] = self._load()

    def _load(self) -> dict[tuple[str, str], dict]:
        if self.path.exists():
            try:
                data = json.loads(self.path.read_text(encoding="utf-8"))
                return {tuple(k.split("||", 1)): v for k, v in data.items()}
            except Exception:
                return {}
        return {}

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {f"{k[0]}||{k[1]}": v for k, v in self.active.items()}
        self.path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")

    def update(
        self,
        opps: list[ArbitrageOpportunity],
        now: float | None = None,
        url_resolver=None,
    ) -> list[dict]:
        """Register this poll's arbs; return the ones that just disappeared.

        Uses each opportunity's own ``detected_at`` (not the poll end time) so
        the reported age/duration reflects when the arb was actually found.
        ``url_resolver(bookmaker, event)`` optionally supplies match-page links.
        """
        now = now or time.time()
        seen: set[tuple[str, str]] = set()
        for o in opps:
            key = (o.event.sr_match_id, o.board_key)
            seen.add(key)
            t = float(getattr(o, "detected_at", None) or now)
            entry = self.active.get(key)
            if entry is None:
                entry = {
                    "first_seen": t,
                    "sr_match_id": o.event.sr_match_id,
                    "home": o.event.home,
                    "away": o.event.away,
                    "market_type": o.market_type,
                    "board_key": o.board_key,
                    "is_live": o.event.is_live,
                }
                self.active[key] = entry
            entry["last_seen"] = max(entry.get("last_seen", t), t)
            entry["latest_profit"] = o.profit_pct
            entry["max_profit"] = max(entry.get("max_profit", -999.0), o.profit_pct)
            entry["books"] = sorted(b.value for b in o.books_involved)
            if url_resolver is not None:
                entry["urls"] = {
                    b.value: url_resolver(b, o.event) for b in o.books_involved
                }

        ended: list[dict] = []
        for key in [k for k in self.active if k not in seen]:
            entry = self.active.pop(key)
            entry["duration_sec"] = round(now - entry["first_seen"], 1)
            entry["ended_at"] = now
            ended.append(entry)
        self._save()
        return ended

    def write_durations(self, ended: list[dict]) -> None:
        if not ended:
            return
        LOGS.mkdir(parents=True, exist_ok=True)
        with DURATIONS_JSONL.open("a", encoding="utf-8") as fh:
            for e in ended:
                e = dict(e)
                e["first_seen_iso"] = _fmt_dt(e["first_seen"])
                e["ended_at_iso"] = _fmt_dt(e.get("ended_at"))
                fh.write(json.dumps(e, sort_keys=True) + "\n")

    def write_live(self, now: float | None = None) -> str:
        """Overwrite ``arb_live.log`` with the current active arbs + their age."""
        now = now or time.time()
        lines = [
            f"ACTIVE ARBITRAGE at {_fmt_dt(now)} ({len(self.active)} live)",
        ]
        for _key, entry in sorted(self.active.items(), key=lambda kv: kv[1]["first_seen"]):
            age = now - entry["first_seen"]
            lines.append(
                f"  {entry['home']} v {entry['away']:<24} "
                f"{entry['market_type']}({entry['board_key']})  "
                f"first_seen={_fmt_dt(entry['first_seen'])}  age={_fmt(age)}  "
                f"max={entry.get('max_profit', 0):+.2f}%  "
                f"books={','.join(entry.get('books', []))}"
            )
            for b, url in (entry.get("urls") or {}).items():
                if url:
                    lines.append(f"      {b}: {url}")
        text = "\n".join(lines) + "\n"
        LOGS.mkdir(parents=True, exist_ok=True)
        LIVE_LOG.write_text(text, encoding="utf-8")
        return text


def _fmt(sec: float) -> str:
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
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(float(ts)))
