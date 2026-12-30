"""When a runner may ask SportyBet again, and one live list shared by all processes.

SportyBet is asked once at the start of a match.  After that a runner asks only
for a reason (every score source lost, an expected change overdue, a score
conflict, odds ids still missing).  AskPacer spaces those requests; live_events()
lets one live-list request serve every runner and the pipeline's match check.
"""
from __future__ import annotations

import random
import time

from Database.Get_data.sportybet_api import api_data
from Database.Get_data.sportybet_api import source_breaker as sb

ASK_GAP = 60.0          # s, never less between two asks of one match
ASK_MAX = 600.0         # s, cap of the growing gap while the answer stays the same
ASK_MAX_LOST = 180.0    # s, cap while SportyBet is the only score source left
JITTER = 20.0           # s, random delay before the first ask
LIST_GAP = 60.0         # s, never less between two live-list requests of ALL processes
LIST_LEASE = 30.0       # s, a silent fetcher loses its turn
LIST_KEY = "sportybet_livelist_shared"


class AskPacer:
    """Spacing of one match's requests: 60, 120, 240 ... s, plus up to 25 % jitter.

    The gap starts again at 60 s when the reason or SportyBet's answer changes."""

    def __init__(self, rng=random.random):
        self._rng = rng
        self.kind = None
        self.step = 0
        self.next = 0.0
        self.last = 0.0

    def due(self, kind, now):
        if kind != self.kind:
            self.kind, self.step = kind, 0
            self.next = max(now, self.last + ASK_GAP) + self._rng() * JITTER
        return kind is not None and now >= self.next

    def asked(self, now, changed):
        """changed: True / False, or None when nothing was sent (cooling down)."""
        if changed is None:
            self.next = now + 30 + self._rng() * JITTER
            return
        self.last = now
        self.step = 0 if changed else self.step + 1
        cap = ASK_MAX_LOST if self.kind == "sources lost" else ASK_MAX
        self.next = now + min(ASK_GAP * 2 ** self.step, cap) * (1 + 0.25 * self._rng())


def live_events(max_age=LIST_GAP, wait=25.0, on_request=None):
    """SportyBet's live list as (events, age in s), fetched by one process for all.

    Raises source_breaker.CoolingDown when no list is available now.  on_request()
    is called right before a real HTTP request."""
    end = time.time() + wait
    while True:
        now = time.time()

        def claim(st):
            if st.get("events") is not None and 0 <= now - st.get("at", 0) <= max_age:
                return (st["events"], now - st["at"]), False
            if now < st.get("lease", 0):
                return "wait", False
            if now < st.get("retry_at", 0):
                return "later", False
            st["lease"] = now + LIST_LEASE
            return "fetch", True

        got = sb._transact(LIST_KEY, claim, "fetch")
        if isinstance(got, tuple):
            return got
        if got == "fetch":
            break
        if got == "later" or now >= end:
            raise sb.CoolingDown("live list: another process asked moments ago")
        time.sleep(0.5)

    def fetch():
        if on_request is not None:
            on_request()
        return api_data.list_live_events(timeout=20)

    def store(**kw):
        sb._transact(LIST_KEY, lambda st: (st.update(lease=0, **kw), True), None)

    try:
        events = sb.call(sb.LIVELIST, fetch) or []
    except sb.CoolingDown:
        store()
        raise
    except BaseException:
        store(retry_at=time.time() + LIST_GAP)
        raise
    store(events=events, at=time.time(), retry_at=0)
    return events, 0.0


def find_item(events, match_id):
    want = f"sr:match:{match_id}"
    return next((e for e in events or [] if e.get("eventId") == want), None)
