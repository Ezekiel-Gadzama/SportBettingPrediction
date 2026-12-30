"""The pipeline's ONE look at SportyBet for matches, shared by all slots.

External recording eligibility (FlashScore / LiveScore / MSport / Mozzart) is
checked in run_full_pipeline.coverage_ok via match_discovery — not here.

Every CHECK_SECONDS (10 min) one check reads the upcoming list and the live list.
Between two checks the pipeline sends SportyBet nothing: slots take matches that are
already queued.  The time of the last check, the refusal count and the upcoming list
are kept on disk, so a restart neither checks again early nor forgets the matches.

A refusal (HTTP 403 / 429 or bizCode 19411) is never retried at once: the next check
comes after 10, 20, 40, then 60 min, and every 10 min again after a success.
"""
from __future__ import annotations

import time
from datetime import datetime

from Database.Get_data.sportybet_api import betgenius
from Database.Get_data.sportybet_api import source_breaker as sb
from Database.Get_data.sportybet_api import upcoming_matches

CHECK_SECONDS = 600.0           # s between two checks
MAX_WAIT = 3600.0               # s, longest wait after repeated refusals
KEEP_LIST = 2 * 3600.0          # s, an older saved upcoming list is not used after a restart
KEY = "match_check"             # state file in source_breaker's folder
_FIELDS = ("eventId", "match_id", "home", "away", "start_ts", "start_time", "start_iso",
           "estimateStartTime", "league", "tournament", "category", "url", "live_url")


def is_refused(e) -> bool:
    return sb.is_refusal(e) or "19411" in str(e) or "rate limit" in str(e).lower()


def _hm(ts):
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S")


class MatchCheck:
    """upcoming: list of match dicts; live: SportyBet live list, or None; *_at: when read."""

    def __init__(self, hours, interval=CHECK_SECONDS, log=print):
        self.hours = hours
        self.interval = float(interval)
        self.log = log
        self.requests = 0               # SportyBet requests of this process (pages count)
        self.upcoming, self.upcoming_at = [], 0.0
        self.live, self.live_at = None, 0.0
        st = sb._read(KEY)
        self.next_at = st.get("next", 0.0)
        now = time.time()
        if 0 <= now - st.get("upcoming_at", 0) <= KEEP_LIST:
            self.upcoming, self.upcoming_at = st.get("upcoming") or [], st["upcoming_at"]
        shared = sb._read(betgenius.LIST_KEY)
        if 0 <= now - shared.get("at", 0) <= 2 * self.interval:
            self.live, self.live_at = shared.get("events"), shared["at"]
        if self.next_at > now:
            self.log(f"match check: last one at {_hm(st.get('last', 0))}, next at {_hm(self.next_at)} "
                     f"({len(self.upcoming)} upcoming matches kept from it)")

    def run(self) -> bool:
        """Do the check if it is due.  True when a list was read."""
        now = time.time()
        if now < self.next_at <= now + MAX_WAIT + self.interval:
            return False

        def claim(st):
            if now < st.get("next", 0) <= now + MAX_WAIT + self.interval:
                return st["next"], False
            st.update(last=now, next=now + self.interval)       # before asking: a crash must not repeat it
            return None, True
        other = sb._transact(KEY, claim, now + self.interval)
        if other is not None:
            self.next_at = other
            return False
        end = sb.until(sb.UPCOMING)
        if end > now:
            self.log(f"match check: SportyBet is cooling down until {_hm(end)}, not asking")
            self._save(next=end)
            return False

        refused = error = None
        got = False
        try:
            self.upcoming = [{k: m.get(k) for k in _FIELDS} for m in self._upcoming()]
            self.upcoming_at = time.time()
            got = True
        except Exception as e:
            refused, error = (e, None) if is_refused(e) else (None, e)
        if refused is None:
            try:
                self.live, self.live_at = self._live()
                got = True
            except Exception as e:
                refused, error = (e, error) if is_refused(e) else (None, error or e)
        self._finish(now, refused, error)
        return got

    # ------------------------------------------------------------ requests
    def _count(self):
        self.requests += 1

    def _upcoming(self):
        real = upcoming_matches._fetch_page

        def page(*a, **k):
            self._count()
            return real(*a, **k)
        upcoming_matches._fetch_page = page
        try:
            return sb.call(sb.UPCOMING, upcoming_matches.get_upcoming_football_matches,
                           self.hours, raise_errors=True)
        finally:
            upcoming_matches._fetch_page = real

    def _live(self):
        for _ in range(12):
            try:
                events, at, _sent = betgenius.shared_live_events(before_request=self._count)
                return events, at
            except sb.CoolingDown:
                if sb.blocked(sb.LIVELIST):
                    raise
                time.sleep(2)           # a runner is reading it right now: use its answer
        raise sb.CoolingDown("live list not available")

    # ------------------------------------------------------------ result
    def _finish(self, start, refused, error):
        n = sb._read(KEY).get("refusals", 0)
        wait = self.interval
        if refused is not None:
            n += 1
            wait = min(self.interval * 2 ** (n - 1), max(MAX_WAIT, self.interval))
            self.log(f"match check REFUSED by SportyBet ({str(refused)[:110]}): refusal {n} in a row, "
                     f"next check in {wait / 60:.0f} min")
        elif error is not None:         # network trouble or a cooldown: says nothing about being welcome
            self.log(f"match check incomplete ({str(error)[:110]}), next check in {wait / 60:.0f} min")
        else:
            n = 0
        self._save(refusals=n, next=max(start + wait, sb.until(sb.UPCOMING)),
                   upcoming=self.upcoming, upcoming_at=self.upcoming_at)
        self.log(f"match check: {len(self.upcoming)} upcoming, "
                 f"{'no live list' if self.live is None else f'{len(self.live)} live'}; "
                 f"{self.requests} SportyBet requests so far; next check at {_hm(self.next_at)}")

    def _save(self, **kw):
        self.next_at = kw["next"]

        def put(st):
            st.update(kw)
            return None, True
        sb._transact(KEY, put, None)
