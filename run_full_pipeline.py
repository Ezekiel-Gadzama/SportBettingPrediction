"""Browser-free live football pipeline (slot scheduler).

1. Every CHECK_SECONDS the shared match check refreshes the upcoming list and
   the SportyBet live list (one request for all slots).
2. apply the coverage gate (coverage_ok): gismo lmtsupport >= 3, or lower
   coverage only when an external source (FlashScore/LiveScore/MSport/Mozzart)
   or SportyBet's second provider (BET_GENIUS) also carries the match.
3. a slot frees as soon as a match's scrapers exit; the next eligible match
   (soonest kickoff) starts lead seconds before kickoff while a slot is free.

Run with `python run_full_pipeline.py --mode api --workers 10 --continuous`.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BROWSER_DIR = ROOT / "Database" / "Data" / "browser"
API_DIR = ROOT / "Database" / "Data" / "pipeline_api"
RUNS_DIR = ROOT / "Database" / "Data" / "pipeline_runs"

COVERAGE_TTL = 300.0       # s, coverage gate decision cache
GATE_SECONDS = 60.0        # s, max gate time per pass
GATE_RETRY = 60.0          # s, coverage check again when a source was unavailable
LATE_START = 3600.0        # s after kickoff: the first half / HT is over, do not start any more
START_GAP = 4.0            # s, start one scraper per gap
TICK = 5.0                 # s, scheduler loop sleep
LIVE_LIST_MAX_AGE = 60.0   # s, live-list freshness

_COVERAGE_CACHE = {}
_LIVE_LIST = {"at": 0.0, "events": None}
_LEVEL1_WAIT_LOG = {}      # match_id -> last log time (not-live-yet skips)


def _log(msg: str):
    print(f"[PIPELINE {datetime.now():%H:%M:%S}] {msg}", flush=True)


def _live_events():
    """SportyBet live list of the last shared match check (never a request), or None."""
    if time.time() - _LIVE_LIST["at"] > LIVE_LIST_MAX_AGE:
        return None
    return _LIVE_LIST["events"]


def _lookup_fs_ls(match, match_id):
    """FlashScore / LiveScore ids for this match.  Down sources are reported."""
    from Database.Get_data.sportybet_api import match_discovery as md
    ext = md.lookup_flashscore_livescore(
        match.get("home") or "", match.get("away") or "", match.get("start_ts"))
    return ext["flashscore"], ext["livescore"], ext["fs_down"], ext["ls_down"]


def _external_live_gate(match, match_id):
    """Any of FlashScore, LiveScore, MSport, Mozzart carries this match."""
    from Database.Get_data.sportybet_api import match_discovery as md
    ok, detail = md.recording_eligible(
        match_id, match.get("home") or "", match.get("away") or "", match.get("start_ts"))
    return ok, detail


def coverage_ok(match: dict, allow_level2: bool = True) -> bool:
    """Coverage gate: only matches SportyBet can be bet on live AND that we can
    record with a real live score.

    * lmtsupport >= 3: gismo is the live source (also when inlivescore is
      false, e.g. Ethiopian Higher League Women 78160674 had score + events).
    * lmtsupport 2 with inlivescore: gismo HAS the live score/events (e.g.
      English League Two / NI Premiership) -> gismo is the live source, accept
      directly (same as lmtsupport >= 3).
    * lmtsupport 2 with liveodds (no inlivescore): SportyBet has live odds but
      gismo has no live score/events (the Jamaica 0:0 problem) -> accepted when
      FlashScore, LiveScore, MSport live list (sr:match id), or Mozzart live
      (betradar id) carries the match.
    * lmtsupport 1 or 0: gismo has no live data, but SportyBet can still offer
      the match live via its 2nd provider (BET_GENIUS, e.g. Tru-Juice 77795398,
      or a U19/youth match gismo does not even list).  Accepted when the SportyBet
      live list shows it via BET_GENIUS AND an external source (FlashScore,
      LiveScore, MSport, or Mozzart) also carries the match; BET_GENIUS then
      drives score/clock, the external source fills events/stats.
    Decisions are cached for COVERAGE_TTL seconds (coverage can change before
    kickoff, the cache keeps the log from repeating every refresh).  A source
    that failed or is in a source_breaker cooldown gives no decision: the
    match is skipped for this pass only and re-checked on the next one.
    Level-1 matches that are not live yet are not cached as a reject.
    """
    from Database.Get_data.sportybet_api import source_breaker as sb
    from Database.Get_data.sportybet_api import betgenius
    match_id = str(match.get("match_id"))
    hit = _COVERAGE_CACHE.get(match_id)
    if hit and time.time() - hit[0] < COVERAGE_TTL:
        match["coverage_level"] = hit[2]
        return hit[1] and (allow_level2 or hit[2] != 2)
    ok = False
    lmt = None
    cache = True
    try:
        from Database.Get_data.sportybet_api import api_data
        try:
            mi = sb.call(sb.GISMO, api_data.gismo, "match_info", match_id) or {}
        except Exception as e:
            # gismo/Sportradar does not list this match at all (e.g. a BET_GENIUS
            # U19/youth match) -> treat as lmtsupport 0 and try the live list.
            if "no such match" in str(e).lower():
                mi = {}
            else:
                raise
        cov = (mi.get("match") or {}).get("coverage") or {}
        lmt = int(cov.get("lmtsupport") or 0)
        detail = (f"lmtsupport={lmt}, inlivescore={cov.get('inlivescore')}, "
                  f"liveodds={cov.get('liveodds')}")
        if lmt >= 3 or (lmt == 2 and cov.get("inlivescore")):
            ok = True
        elif lmt == 2 and cov.get("liveodds"):
            ok, found = _external_live_gate(match, match_id)
            if ok:
                _log(f"accept {match_id}: {detail} -> live data from {found}")
            elif "unavailable" in found or "retry" in found:
                cache = False
                _log(f"skip {match_id} for now: {detail}, {found}")
            else:
                _log(f"skip {match_id}: {detail} and {found}")
        elif lmt in (0, 1):
            events = _live_events()
            if events is None:
                cache = False
                _log(f"skip {match_id} for now: {detail}, live list unavailable - re-check next pass")
            else:
                live_ev = betgenius.live_item(match_id, events)
                if live_ev is None:
                    cache = False
                    match["wait_for_check"] = True      # only the next live list can change this
                    last = _LEVEL1_WAIT_LOG.get(match_id, 0)
                    if time.time() - last >= COVERAGE_TTL:
                        _LEVEL1_WAIT_LOG[match_id] = time.time()
                        _log(f"skip {match_id}: {detail}, SportyBet not offering live yet")
                elif betgenius.is_finished(live_ev) or betgenius.is_second_half(live_ev):
                    src = betgenius.live_source_type(live_ev) or "unknown"
                    _log(f"skip {match_id}: {detail}, SportyBet live ({src}) but "
                         f"already {live_ev.get('matchStatus')}")
                else:
                    src = betgenius.live_source_type(live_ev) or "unknown"
                    match["live_source"] = src
                    # BET_GENIUS (2nd provider) drives score/clock, but an external
                    # source (FlashScore/LiveScore/MSport/Mozzart) must ALSO carry
                    # the match before we scrape it (reliability / validation).
                    ok_ext, found = _external_live_gate(match, match_id)
                    if ok_ext:
                        ok = True
                        if src == "BET_GENIUS":
                            match["live_source"] = "betgenius"
                            _log(f"accept {match_id}: {detail}, SportyBet live via BET_GENIUS "
                                 f"+ external ({found})")
                        else:
                            _log(f"accept {match_id}: {detail}, SportyBet live ({src}) "
                                 f"-> live data from {found}")
                    elif "unavailable" in found or "retry" in found:
                        cache = False
                        _log(f"skip {match_id} for now: {detail}, SportyBet live ({src}), {found}")
                    else:
                        _log(f"skip {match_id}: {detail}, SportyBet live ({src}) but {found}")
        else:
            _log(f"skip {match_id}: no live betting / live tracker ({detail})")
    except sb.CoolingDown:
        cache = False
        _log(f"skip {match_id} for now: gismo cooling down - re-check next pass")
    except Exception as e:
        cache = not sb.is_source_error(e)
        _log(f"coverage check failed for {match_id}: {e}")
    if cache:
        _COVERAGE_CACHE[match_id] = (time.time(), ok, lmt)
    match["coverage_level"] = lmt
    return ok and (allow_level2 or lmt != 2)


def _live_first_half_matches(events, exclude_ids=()):
    """Live SportyBet football still in the first half / HT, not excluded."""
    from Database.Get_data.sportybet_api import betgenius
    from Database.Get_data.sportybet_api.live_matches import build_match_url, is_srl
    if not events:
        return []
    ex = {str(x) for x in exclude_ids}
    out = []
    for e in events:
        mid = str(e.get("eventId") or "").split(":")[-1]
        if not mid or mid in ex:
            continue
        if not betgenius.is_first_half_or_ht(e):
            continue
        cat = (e.get("sport") or {}).get("category") or {}
        tour = cat.get("tournament") or {}
        est = e.get("estimateStartTime")
        start_ts = int(est // 1000) if isinstance(est, (int, float)) else int(time.time())
        m = {
            "eventId": e.get("eventId"),
            "match_id": mid,
            "home": e.get("homeTeamName"),
            "away": e.get("awayTeamName"),
            "start_ts": start_ts,
            "start_time": None,
            "league": tour.get("name") or "",
            "tournament": tour.get("name") or "",
            "category": cat.get("name") or "",
            "live_source": betgenius.live_source_type(e),
            "matchStatus": e.get("matchStatus"),
            "from_live_list": True,
        }
        if is_srl(m):
            continue
        m["url"] = build_match_url(m)
        out.append(m)
    return out


def _start_scraper(mode: str, m: dict):
    mid = str(m.get("match_id"))
    if mode == "api":
        cmd = [sys.executable, "-m", "Database.Get_data.sportybet_api.live_runner",
               mid, "--out-dir", str(API_DIR)]
    else:
        cmd = [sys.executable, "-m", "Database.Get_data.browser_scraper.live_runner",
               mid, "--out-dir", str(BROWSER_DIR)]
    _log(f"start {mode}: {' '.join(cmd)}")
    return subprocess.Popen(cmd, cwd=str(ROOT))


class Slots:
    """Slot scheduler.

    found    seen by a check, coverage gate not decided yet
    pending  accepted, waiting for kickoff - lead time, or for a free slot
    running  being recorded
    used     finished or given up, never picked again
    """

    def __init__(self, mode, workers, time_filter_hours, grace_s, require_coverage,
                 check_seconds=None):
        from Database.Get_data.sportybet_api import match_check
        self.modes = ["browser", "api"] if mode == "both" else [mode]
        self.workers = workers
        self.grace_s = grace_s
        self.require_coverage = require_coverage
        self.used, self.found, self.pending, self.running = set(), {}, {}, {}
        self.results = []
        self.last_start = 0.0
        self.check = match_check.MatchCheck(
            time_filter_hours, check_seconds or match_check.CHECK_SECONDS, _log)
        self.take_lists()               # what the last check before a restart had found

    # ---------------------------------------------------------------- lists
    def take_lists(self):
        """Queue new matches and move the kickoff of queued ones."""
        now = time.time()
        _LIVE_LIST.update(events=self.check.live, at=self.check.live_at)
        waiting = {**self.found, **self.pending}
        listed = set()
        for m in self.check.upcoming:
            mid = str(m.get("match_id"))
            listed.add(mid)
            if mid in waiting:
                self._move_kickoff(waiting[mid], m)
            elif (m.get("start_ts") or 0) > now + 30 and mid not in self.used and mid not in self.running:
                self.found[mid] = dict(m)
        live = {str(e.get("eventId") or "").split(":")[-1] for e in self.check.live or []}
        for mid, m in list(self.pending.items()):
            # gone from both lists: moved out of the time window, or cancelled.  Only
            # when the next check still comes before its start, in case it reappears.
            if (mid not in listed and mid not in live and not m.get("from_live_list")
                    and self.check.upcoming_at and now - self.check.upcoming_at < 60
                    and (m.get("start_ts") or 0) + self.grace_s > self.check.next_at):
                self.pending.pop(mid)
                _log(f"unqueued {mid} {m.get('home')} vs {m.get('away')}: no longer listed for "
                     f"{m.get('start_time')} (moved or cancelled)")
        busy = self.used | set(self.running) | set(self.pending) | set(self.found)
        for m in _live_first_half_matches(_live_events(), exclude_ids=busy):
            self.found[str(m["match_id"])] = m
        for m in self.found.values():
            m["next_gate"] = 0

    @staticmethod
    def _move_kickoff(m, new):
        if not new.get("start_ts") or new["start_ts"] == m.get("start_ts"):
            return
        _log(f"kickoff moved {m.get('match_id')} {m.get('home')} vs {m.get('away')}: "
             f"{m.get('start_time')} -> {new.get('start_time')}")
        for k in ("start_ts", "start_time", "start_iso", "estimateStartTime"):
            m[k] = new.get(k)

    def gate(self):
        """Coverage gate for found matches, soonest kickoff first (no SportyBet request)."""
        t0 = time.time()
        for mid, m in sorted(self.found.items(), key=lambda x: x[1].get("start_ts") or 0):
            now = time.time()
            if now - t0 > GATE_SECONDS:
                return
            if (m.get("start_ts") or 0) + LATE_START < now:
                self.found.pop(mid)
                continue
            if now < m.get("next_gate", 0):
                continue
            m.pop("wait_for_check", None)
            if not self.require_coverage or coverage_ok(m):
                self.pending[mid] = self.found.pop(mid)
                _log(f"queued {mid} {m.get('home')} vs {m.get('away')} "
                     f"@ {m.get('start_time')} league={m.get('league')}")
            elif mid in _COVERAGE_CACHE:
                self.found.pop(mid)             # rejected; the next check may bring it again
            elif m.get("wait_for_check"):
                m["next_gate"] = self.check.next_at
            else:
                m["next_gate"] = now + GATE_RETRY

    # ---------------------------------------------------------------- slots
    def _too_late(self, m, now):
        """Why a queued match can no longer be recorded from the first half / HT on."""
        if float(m.get("start_ts") or 0) + LATE_START < now:
            return "kickoff was too long ago"
        events = _live_events()
        if events is None:
            return None
        from Database.Get_data.sportybet_api import betgenius
        ev = betgenius.live_item(m.get("match_id"), events)
        if ev is not None and (betgenius.is_finished(ev) or betgenius.is_second_half(ev)):
            return f"SportyBet shows {ev.get('matchStatus')}"
        if ev is None and m.get("from_live_list"):
            return "gone from the live list"
        return None

    def _level_quotas(self):
        """Even split of self.workers across coverage levels 1-4; the remainder
        goes to the lowest levels first."""
        # TESTING-ONLY: level-aware distribution.  Remove this (and the
        # level-aware start_if_ready) once coverage testing is complete and we
        # go back to pure earliest-kickoff scheduling.
        base, extra = divmod(self.workers, 4)
        q = {1: base, 2: base, 3: base, 4: base}
        for l in (1, 2, 3, 4):
            if extra <= 0:
                break
            q[l] += 1
            extra -= 1
        return q

    def start_if_ready(self):
        """Start one ready match, distributing slots evenly across levels 1-4.
        A level with no ready match yields its capacity to the lowest level that
        still has one."""
        now = time.time()
        if now - self.last_start < START_GAP:
            return
        if len(self.running) >= self.workers:
            return
        quotas = self._level_quotas()
        run = {1: 0, 2: 0, 3: 0, 4: 0}
        for r in self.running.values():
            lvl = int(r["match"].get("coverage_level") or 0)
            if lvl in run:
                run[lvl] += 1
        ready = []
        for mid, m in self.pending.items():
            if float(m.get("start_ts") or 0) + self.grace_s <= now:
                ready.append((mid, m))
        if not ready:
            return
        by_level = {1: [], 2: [], 3: [], 4: []}
        for mid, m in ready:
            lvl = int(m.get("coverage_level") or 0)
            if lvl not in by_level:
                lvl = 3
            by_level[lvl].append((mid, m))
        for l in (1, 2, 3, 4):
            by_level[l].sort(key=lambda x: float(x[1].get("start_ts") or 0))
        chosen = None
        for l in (1, 2, 3, 4):
            if run[l] < quotas[l] and by_level[l]:
                chosen = l
                break
        if chosen is None:
            for l in (1, 2, 3, 4):
                if by_level[l]:
                    chosen = l
                    break
        if chosen is None:
            return
        for mid, m in by_level[chosen]:
            self.pending.pop(mid)
            why = self._too_late(m, now)
            if why:
                self.used.add(mid)
                _log(f"skip start {mid}: {why} (only first half / HT is startable)")
                continue
            procs = {}
            for md in self.modes:
                # Level 1 has no Sportradar tracker on the SportyBet page.
                # The API runner already uses FlashScore / LiveScore / live list.
                if md == "browser" and int(m.get("coverage_level") or 0) == 1:
                    _log(f"skip browser for {mid}: level 1 has no tracker; API only")
                    continue
                try:
                    procs[md] = _start_scraper(md, m)
                except Exception as e:
                    _log(f"start {md} failed for {mid}: {e}")
            if not procs:
                self.used.add(mid)
                _log(f"skip start {mid}: no scraper for this mode/level")
                continue
            self.running[mid] = {"match": m, "procs": procs, "exit": {}, "started_at": now}
            self.last_start = now
            _log(f"started {mid} {m.get('home')} vs {m.get('away')} "
                 f"(running={len(self.running)}/{self.workers}, level={m.get('coverage_level')})")
            return

    def collect_finished(self):
        for mid, r in list(self.running.items()):
            for md, p in r["procs"].items():
                rc = p.poll()
                if rc is not None:
                    r["exit"].setdefault(md, rc)
            if len(r["exit"]) < len(r["procs"]):
                continue
            self.running.pop(mid)
            self.used.add(mid)
            r["finished_at"] = time.time()
            self.results.append(r)
            _log(f"finished {mid} {r['match'].get('home')} vs {r['match'].get('away')} "
                 f"exit={r.get('exit')}")

    def step(self):
        if self.check.run():
            self.take_lists()
        self.collect_finished()
        self.start_if_ready()
        self.gate()

    def idle(self):
        return not (self.found or self.pending or self.running)


def run_slots(mode: str, workers: int, time_filter_hours: float, grace_s: float,
              require_coverage: bool, continuous: bool, check_seconds: float = None):
    """Slot-based scheduler: see Slots.  A finished match frees its slot for the
    next queued one; it never triggers a match check."""
    s = Slots(mode, workers, time_filter_hours, grace_s, require_coverage, check_seconds)
    while True:
        s.step()
        if not continuous and s.idle():
            break
        time.sleep(TICK)
    return s.results


def summarize(results):
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    out = []
    for r in results:
        m = r["match"]
        out.append({
            "match_id": m.get("match_id"),
            "home": m.get("home"), "away": m.get("away"),
            "start_time": m.get("start_time"), "start_ts": m.get("start_ts"),
            "league": m.get("league"),
            "exit": r.get("exit"),
            "started_at": r.get("started_at"),
            "finished_at": time.time(),
        })
    path = RUNS_DIR / f"pipeline_run_{datetime.now():%Y%m%d_%H%M%S}.json"
    path.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    _log(f"summary written {path}")
    return path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["browser", "api", "both"], default="both")
    ap.add_argument("--workers", type=int, default=1,
                    help="number of matches to run concurrently (distinct matches)")
    ap.add_argument("--time-filter-hours", type=float, default=2)
    ap.add_argument("--lead-seconds", type=float, default=180.0,
                    help="start the scrapers this many seconds BEFORE the scheduled "
                         "kickoff (default 180 = 3 min, so early kickoffs are not missed)")
    ap.add_argument("--grace", type=float, default=None,
                    help="legacy override: seconds after scheduled kickoff to start scrapers")
    ap.add_argument("--check-seconds", type=float, default=600.0,
                    help="seconds between two match checks (SportyBet upcoming + live list, "
                         "one check for all slots; default 600). Refusals lengthen it.")
    ap.add_argument("--no-coverage-gate", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="only list chosen matches")
    ap.add_argument("--continuous", action="store_true",
                    help="when a batch ends, pick new upcoming matches (updated gate) and keep going")
    args = ap.parse_args()

    for d in (BROWSER_DIR, API_DIR):
        d.mkdir(parents=True, exist_ok=True)
    grace_s = args.grace if args.grace is not None else -args.lead_seconds

    if args.dry_run:
        s = Slots(args.mode, args.workers, args.time_filter_hours, grace_s,
                  not args.no_coverage_gate, args.check_seconds)
        if s.check.run():
            s.take_lists()
        while any(not m.get("next_gate") for m in s.found.values()):
            s.gate()
        for m in sorted(s.pending.values(), key=lambda m: m.get("start_ts") or 0):
            _log(f"candidate {m.get('match_id')} {m.get('home')} vs {m.get('away')} "
                 f"@ {m.get('start_time')} league={m.get('league')} "
                 f"level={m.get('coverage_level')} url={m.get('url')}")
        return 0

    results = run_slots(args.mode, args.workers, args.time_filter_hours, grace_s,
                        require_coverage=not args.no_coverage_gate,
                        continuous=args.continuous, check_seconds=args.check_seconds)
    summarize(results)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
