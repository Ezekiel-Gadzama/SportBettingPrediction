"""When may a runner ask SportyBet again, and which event is the same event?  (No network here.)

SportyBet is asked once at the start of a match.  After that only for a reason:

    lost     every score / clock source of the match has failed or gone stale
    overdue  kickoff, half-time, second half, full time or the end of extra time /
             penalties should have come long ago
    score    the sources disagree about the score for longer than SCORE_GRACE
    ids      the start had to use a fallback and the odds socket still needs
             SportyBet's own ids

Normal half-time and quiet play are no reason: a source counts as healthy as long as
it answers, whether or not anything changed.  Requests of one match are at least GAP
apart and grow while the answers bring nothing new.
"""
from __future__ import annotations

import random

GAP = 60.0                  # s, shortest distance between two requests of one match
MAX_GAP = {"lost": 180.0, "overdue": 600.0, "score": 600.0, "ids": 600.0}
JITTER = 20.0               # s, random delay of the first request for a reason
COOLING_RETRY = 30.0        # s, look again while SportyBet is cooling down (sends nothing)

SOURCE_FRESH = 75.0         # s, a source without a valid answer for longer is stale
SOURCES_LOST = 60.0         # s without any healthy source
SCORE_GRACE = 120.0         # s

# s after which the next phase is overdue
KICKOFF_LATE = 300.0
FIRST_HALF_MAX = 57 * 60.0          # match clock: 45 + 12 min added time
SECOND_HALF_MAX = 105 * 60.0        # match clock: 90 + 15
HALFTIME_MAX = 25 * 60.0
EXTRA_TIME_MAX = 50 * 60.0          # both halves and the breaks around them
PENALTIES_MAX = 30 * 60.0
OTHER_MAX = 30 * 60.0               # interrupted, unknown status

RANK = {"prematch": 0, "1st": 1, "ht": 2, "2nd": 3, "et": 4, "pens": 5, "ended": 6}


def phase_of(status, period="1st", is_live=True, finished=False):
    """prematch | 1st | ht | 2nd | et | pens | ended | other, from any source's status text."""
    low = str(status or "").strip().lower()
    if finished or low in ("ended", "finished", "ft", "aet", "after extra time", "after penalties"):
        return "ended"
    if not is_live:
        return "prematch"
    if "extra" in low or low in ("et", "overtime"):
        return "et"
    if "penalt" in low or low == "pen":
        return "pens"
    if low in ("ht", "halftime", "half time", "half-time", "break"):
        return "ht"
    if low in ("1st half", "1st", "h1", "1h"):
        return "1st"
    if low in ("2nd half", "2nd", "h2", "2h"):
        return "2nd"
    if low in ("", "not started", "about to start", "not start", "scheduled"):
        return "2nd" if period == "2nd" else "1st"
    return "other"


class Overdue:
    """Tracks how long the match has been in its phase."""

    def __init__(self):
        self.phase, self.since = None, 0.0

    def check(self, now, phase, clock_sec, kickoff):
        if phase != self.phase:
            self.phase, self.since = phase, now
        stay = now - self.since
        if phase == "prematch":
            if kickoff and now - kickoff > KICKOFF_LATE:
                return f"kickoff overdue by {(now - kickoff) / 60:.0f} min"
        elif phase == "1st" and (clock_sec or stay) > FIRST_HALF_MAX:
            return f"half-time overdue (clock {(clock_sec or stay) / 60:.0f} min)"
        elif phase == "ht" and stay > HALFTIME_MAX:
            return f"second half overdue ({stay / 60:.0f} min of half-time)"
        elif phase == "2nd" and (clock_sec or stay) > SECOND_HALF_MAX:
            return f"full time overdue (clock {(clock_sec or stay) / 60:.0f} min)"
        elif phase == "et" and stay > EXTRA_TIME_MAX:
            return f"end of extra time overdue ({stay / 60:.0f} min)"
        elif phase == "pens" and stay > PENALTIES_MAX:
            return f"end of penalties overdue ({stay / 60:.0f} min)"
        elif phase == "other" and stay > OTHER_MAX:
            return f"no known match phase for {stay / 60:.0f} min"
        return None


class Spacing:
    """Spaces the requests of one match."""

    def __init__(self, rng=random.random):
        self._rng = rng
        self.kind = None
        self.step = 0
        self.last = 0.0         # last request
        self.next = 0.0

    def due(self, kind, now):
        if kind is None:
            self.kind = None
            return False
        if kind != self.kind:
            self.kind, self.step = kind, 0
            self.next = max(now, self.last + GAP) + JITTER * self._rng()
        return now >= self.next

    def asked(self, now, changed=False, cooling=False):
        if cooling:             # nothing was sent
            self.next = now + COOLING_RETRY * (1 + 0.5 * self._rng())
            return
        self.last = now
        self.step = 0 if changed else self.step + 1
        gap = min(GAP * 2 ** self.step, MAX_GAP.get(self.kind, 600.0)) if self.step else GAP
        self.next = now + gap * (1 + 0.25 * self._rng())


# ---------------------------------------------------------------- same event, two sources
_SAME = {"own goal": "goal", "yellow/red card": "red card", "injured": "injury"}


def _minute(label):
    digits = ""
    for ch in str(label if label is not None else ""):
        if not ch.isdigit():
            break
        digits += ch
    return int(digits) if digits else None


class EventBook:
    """Events written so far, per provider: each can absorb one report of the same event."""

    def __init__(self):
        self.items = {"gismo": [], "external": []}

    def add(self, side, typ, team, minute, score=None):
        t = str(typ or "").strip().lower()
        self.items[side].append([_SAME.get(t, t), team, _minute(minute), score, False])

    def absorb(self, side, typ, team, minute, score=None):
        """True when `side` already wrote this event (goals: same score after it, other
        events: same type and team within a minute)."""
        t = str(typ or "").strip().lower()
        t, m = _SAME.get(t, t), _minute(minute)
        for it in self.items[side]:
            if it[4] or it[0] != t:
                continue
            if t == "goal" and score and it[3]:
                same = score == it[3]
            else:
                near = 2 if t == "goal" else 1
                same = it[1] == team and m is not None and it[2] is not None and abs(m - it[2]) <= near
            if same:
                it[4] = True
                return True
        return False
