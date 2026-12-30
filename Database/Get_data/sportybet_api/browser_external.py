"""FlashScore / LiveScore for the Selenium browser scraper (scrape_live_match.py).

Same roles as in live_runner (browser-free runner):

  * Sportradar coverage level (gismo match_info.coverage).  lmtsupport 2 with
    inlivescore false = SportyBet live odds but no Sportradar tracker: the page
    shows "Match Not Covered" (no score / clock / events / stats widget).  For
    those matches (fs_driven) FlashScore drives score, clock, period, finished
    detection, events and core stats; odds still come from the page.
  * Every match: FlashScore stats the page lacks (xG, big chances, passes ...)
    are merged into the snapshot row without overwriting a column the DOM
    provides.  The DOM stat names already equal FlashScore's CORE_STATS
    suffixes (home_shots_on_target, home_corner_kicks, home_ball_possession,
    home_attempts ...), so the overlap check is a plain column-name check.
  * LiveScore lineups when no other source has a lineup.

factsCenter/event is NOT used for the lookup (rate-limited per IP, bizCode
19411, and the API runners already poll it); names / kickoff come from the
live list (commonThumbnailEvents) or gismo match_info.
"""
from __future__ import annotations

import random
import time

from Database.Get_data.sportybet_api import api_data
from Database.Get_data.sportybet_api import betgenius
from Database.Get_data.sportybet_api import flashscore_api
from Database.Get_data.sportybet_api import livescore_api
from Database.Get_data.sportybet_api import source_breaker as sb

LIVE_STAGES = ("1st half", "halftime", "2nd half", "extra time", "penalties")


def _has(v) -> bool:
    """A real value; the DOM's 'N/A' placeholders and the page's '-' (no data) are not."""
    return v is not None and str(v).strip() not in ("", "N/A", "None", "nan", "-", "--", "—")


def _pct_to_float(v):
    """DOM '55%' -> 55.0 so a stat column has one type whichever source wrote it."""
    if isinstance(v, str) and v.strip().endswith("%"):
        try:
            return float(v.strip()[:-1])
        except ValueError:
            return v
    return v


class BrowserExternal:
    """FlashScore / LiveScore state for one browser-scraped match."""

    def __init__(self, match_id, log=print):
        self.mid = str(match_id)
        self.log = log
        self.t_start = time.time()
        self.coverage = {}
        self.coverage_known = False
        self.fs_driven = False
        self.home = self.away = ""
        self.gismo_home = self.gismo_away = ""
        self.start_ts = None
        self.country = self.league = ""

        self.fs_id = None
        self.fs_core = {}
        self.fs_stats = {}
        self.fs_seen_incidents = set()
        self.latest_event = {}
        self.ls_id = None
        self.ls_lineups = {}

        self.fc = {}                    # factsCenter live-list item (fallback live source)
        self.fc_wall = None
        self.score_source = "browser"
        self.stats_source = None
        self.browser_owned = set()      # stat columns the DOM has delivered at least once
        self.finished = False
        self.saw_live = False
        self._clock_last = (None, -1)   # (period, second): never let the clock regress

        now = time.time()
        self.next_core = self.next_inc = now
        self.next_stats = now + 15
        self.next_lookup = now + 120
        self.next_fc = now
        self.fc_gap, self.fc_sig = 60.0, None
        self._err_logged = {}

    # ------------------------------------------------------------ setup
    def setup(self, dom_home="", dom_away="", page_not_covered=None):
        """Coverage level, team names, kickoff, then FlashScore / LiveScore lookup."""
        try:
            m = (sb.call(sb.GISMO, api_data.gismo, "match_info", self.mid) or {}).get("match") or {}
            self.coverage = m.get("coverage") or {}
            self.coverage_known = bool(self.coverage)
            teams = m.get("teams") or {}
            self.gismo_home = (teams.get("home") or {}).get("name") or ""
            self.gismo_away = (teams.get("away") or {}).get("name") or ""
            self.start_ts = (m.get("_dt") or {}).get("uts") or self.start_ts
        except Exception as e:
            self.log(f"[EXT] gismo match_info err: {repr(e)[:140]}")
        self._live_list_item()
        if self.coverage_known:
            lmt = int(self.coverage.get("lmtsupport") or 0)
            self.fs_driven = not (self.coverage.get("inlivescore") or lmt >= 3)
        else:
            # gismo unreachable: trust the page ("Match Not Covered" = no tracker)
            self.fs_driven = bool(page_not_covered)
        if not self.home:
            self.home = self.gismo_home or (dom_home if dom_home != "Unknown" else "")
            self.away = self.gismo_away or (dom_away if dom_away != "Unknown" else "")
        if self.fs_driven:
            self.score_source = "factscenter"
        self.log(f"[EXT] coverage lmtsupport={self.coverage.get('lmtsupport')} "
                 f"inlivescore={self.coverage.get('inlivescore')} -> "
                 f"live source={'flashscore' if self.fs_driven else 'browser'}")
        self.lookup()
        try:
            if self.fs_id:
                if self.fs_driven:
                    self._poll_core()
                    self.next_core = time.time() + 5
                self._poll_stats()
        except Exception as e:
            self.log(f"[EXT] initial flashscore poll err: {repr(e)[:140]}")

    def _live_list_item(self):
        """SportyBet's own names / kickoff / score from the live list all processes share."""
        try:
            for ev in betgenius.shared_live_events(before_request=lambda: self.log(
                    "[EXT] SportyBet request (live list): " + ("start" if not self.fc else "FlashScore has no data")))[0]:
                if ev.get("eventId") == f"sr:match:{self.mid}":
                    self.fc = ev
                    self.fc_wall = time.time()
                    self.home = ev.get("homeTeamName") or self.home
                    self.away = ev.get("awayTeamName") or self.away
                    self.start_ts = ev.get("estimateStartTime") or self.start_ts
                    cat = (ev.get("sport") or {}).get("category") or {}
                    self.country = cat.get("name") or self.country
                    self.league = (cat.get("tournament") or {}).get("name") or self.league
                    return ev
        except Exception as e:
            self._log_once("live_list", f"[EXT] live list err: {repr(e)[:140]}")
        return None

    def lookup(self):
        if not self.fs_id and self.home and self.away and not sb.blocked(sb.FLASHSCORE):
            try:
                ev = flashscore_api.find_match(self.home, self.away, self.start_ts)
                if ev:
                    self.fs_id = ev["id"]
                    if self.fs_driven:
                        self.score_source = "flashscore"
                    self.log(f"[EXT] flashscore match {self.fs_id}: {ev['home']} v {ev['away']} "
                             f"({ev['league']}, name score {ev.get('match_score')}) "
                             f"role={'live source' if self.fs_driven else 'extra stats'}")
                else:
                    self.log("[EXT] flashscore: match not found (will retry)")
            except Exception as e:
                self.log(f"[EXT] flashscore lookup err: {repr(e)[:140]}")
        if not self.ls_id and self.home and self.away and self.start_ts:
            try:
                ev = sb.call(sb.LIVESCORE, livescore_api.find_match, self.home, self.away, self.start_ts)
                if ev:
                    self.ls_id = ev["id"]
                    self.log(f"[EXT] livescore match {self.ls_id}: {ev['home']} v {ev['away']} "
                             f"(lineup fallback)")
            except sb.CoolingDown:
                pass
            except Exception as e:
                self.log(f"[EXT] livescore lookup err: {repr(e)[:140]}")

    def _log_once(self, key, msg, every=300.0):
        last = self._err_logged.get(key, 0.0)
        if time.time() - last >= every:
            self._err_logged[key] = time.time()
            self.log(msg)

    # ------------------------------------------------------------ polling
    def poll(self, now=None):
        """Run the due external polls; returns new FlashScore incidents (fs_driven)."""
        now = now or time.time()
        new_events = []
        try:
            if self.fs_id and self.fs_driven and now >= self.next_core:
                self.next_core = now + 5
                self._poll_core()
            if self.fs_id and self.fs_driven and now >= self.next_inc:
                self.next_inc = now + 8
                new_events = self._poll_incidents()
            if self.fs_id and now >= self.next_stats:
                self.next_stats = now + (15 if self.fs_driven else 30)
                self._poll_stats()
            if not self.fs_id and now >= self.next_lookup and now - self.t_start < 1800:
                self.next_lookup = now + 120
                if not self.fc and not self.home:
                    self._live_list_item()
                self.lookup()
            if self.fs_driven and not self.fs_core and now >= self.next_fc:
                self._poll_factscenter()
                # only while FlashScore is missing; rarer when nothing changes
                sig = [self.fc.get(k) for k in ("setScore", "matchStatus", "status")]
                self.fc_gap = 60.0 if sig != self.fc_sig else min(self.fc_gap * 2, 180.0)
                self.fc_sig = sig
                self.next_fc = now + self.fc_gap * (1 + 0.25 * random.random())
        except Exception as e:
            self._log_once("poll", f"[EXT] external poll err: {repr(e)[:140]}", every=60)
        return new_events

    def _poll_core(self):
        try:
            c = sb.call(sb.FLASHSCORE, flashscore_api.core, self.fs_id, timeout=8, tries=1)
        except sb.CoolingDown:
            self.fs_core = {}       # FlashScore cooling down: the live list takes over
            return
        if not c:
            return
        self.fs_core = c
        if c.get("status") in (2, 3) or c.get("stage") in LIVE_STAGES:
            self.saw_live = True
        if c.get("finished"):
            self.finished = True

    def _poll_stats(self):
        try:
            st = sb.call(sb.FLASHSCORE, flashscore_api.stats, self.fs_id, timeout=8, tries=1)
        except sb.CoolingDown:
            return
        if st:
            self.fs_stats = st

    def _poll_incidents(self):
        out = []
        try:
            incs = sb.call(sb.FLASHSCORE, flashscore_api.incidents, self.fs_id, timeout=8, tries=1)
        except sb.CoolingDown:
            return out
        for inc in incs:
            if inc["id"] in self.fs_seen_incidents:
                continue
            self.fs_seen_incidents.add(inc["id"])
            out.append({"event_minute": inc["event_minute"], "event_type": inc["event_type"],
                        "event_team": inc["event_team"], "event_player": inc.get("player"),
                        "event_source": "flashscore"})
        if incs:
            last = incs[-1]
            self.latest_event = {"latest_event_minute": last.get("minute"),
                                 "latest_event_type": last.get("event_type"),
                                 "latest_event_team": last.get("event_team")}
        return out

    def _poll_factscenter(self):
        """No FlashScore data for an uncovered match: SportyBet's live-list score/clock."""
        ev = self._live_list_item()
        if ev is None:
            return
        st = str(ev.get("status") or "")
        ms = str(ev.get("matchStatus") or "").lower()
        if st in ("1", "4") or ms in ("h1", "ht", "h2", "1st half", "2nd half", "halftime"):
            self.saw_live = True
        if ms in ("ended", "finished", "ft", "aet", "pen", "postponed", "cancelled", "abandoned"):
            self.finished = True

    # ------------------------------------------------------------ live state (fs_driven)
    def is_halftime(self):
        if self.fs_core:
            return self.fs_core.get("stage") == "halftime"
        return str(self.fc.get("matchStatus") or "").lower() in ("ht", "halftime", "half time")

    def live_state(self, now=None):
        """Score / clock / period for an fs_driven row, or None before kickoff / without data."""
        now = now or time.time()
        if self.fs_core:
            return self._fs_state(now)
        if self.fc and self.saw_live:
            return self._fc_state(now)
        return None

    def _fs_state(self, now):
        c = self.fs_core
        stage = c.get("stage") or ""
        if not (c.get("status") in (2, 3) or stage in LIVE_STAGES):
            return None
        out = {"match_score_home": c.get("score_home") if c.get("score_home") is not None else 0,
               "match_score_away": c.get("score_away") if c.get("score_away") is not None else 0,
               "match_added_time": "N/A"}
        # same labels as the DOM scoreboard (sr-lmt-plus-scb__s-cap): 1st / 2nd
        if stage in ("2nd half", "ended", "after extra time", "after penalties") or c.get("finished"):
            period = "2nd"
        elif stage in ("extra time", "penalties"):
            period = stage
        else:
            period = "1st"
        out["match_period"] = period
        sec = flashscore_api.clock_seconds(c, now)
        if stage == "extra time" and c.get("stage_start"):
            sec = 90 * 60 + max(0, int(now - c["stage_start"]))
        if c.get("finished"):
            sec = 90 * 60
        if sec is None:
            out["match_minute"] = out["match_second"] = "N/A"
            return out
        end = 45 * 60 if period == "1st" else 90 * 60 if period == "2nd" else 120 * 60
        if stage in ("1st half", "2nd half", "extra time") and sec > end:
            extra = int(sec - end)
            if extra <= 20 * 60:
                out["match_added_time"] = "+%02d:%02d" % (extra // 60, extra % 60)
            sec = end
        sec = int(sec)
        last_period, last_sec = self._clock_last
        if last_period == period and sec < last_sec:
            sec = last_sec
        self._clock_last = (period, sec)
        out["match_minute"], out["match_second"] = sec // 60, sec % 60
        return out

    def _fc_state(self, now):
        ev = self.fc
        out = {"match_added_time": "N/A"}
        try:
            h, a = (int(x) for x in str(ev.get("setScore") or "0:0").split(":"))
            out["match_score_home"], out["match_score_away"] = h, a
        except ValueError:
            out["match_score_home"] = out["match_score_away"] = 0
        ms = str(ev.get("matchStatus") or "").lower()
        out["match_period"] = "2nd" if ms in ("h2", "2nd half") or self.finished else "1st"
        try:
            mm, ss = str(ev.get("playedSeconds")).split(":", 1)
            sec = int(mm) * 60 + int(float(ss))
            if not self.is_halftime() and not self.finished:
                sec += int(now - (self.fc_wall or now))
            out["match_minute"], out["match_second"] = sec // 60, sec % 60
        except (TypeError, ValueError):
            out["match_minute"] = out["match_second"] = "N/A"
        return out

    # ------------------------------------------------------------ stats merge
    def merge_stats(self, data, ready=True):
        """Add FlashScore stats to a browser row without overwriting DOM columns.

        A FlashScore column is filled only while the DOM has never delivered a
        value for it in this match (DOM 'N/A' placeholders do not count), so a
        column is not switched between providers poll by poll.  ready=False
        (covered match before the first LMT/page-stats pass) holds FlashScore
        back so DOM-only columns are known before anything is filled.
        """
        core = flashscore_api.core_stat_columns()
        for k in core:
            if k in data:
                data[k] = _pct_to_float(data[k])
        dom_core = any(_has(data.get(k)) for k in core)
        fs_core = False
        if ready:
            for k, v in (self.fs_stats or {}).items():
                if _has(data.get(k)):
                    self.browser_owned.add(k)
                    continue
                if k in self.browser_owned:
                    continue
                data[k] = v
                fs_core = fs_core or k in core
        if dom_core and fs_core:
            self.stats_source = "browser+flashscore"
        elif dom_core:
            self.stats_source = "browser"
        elif fs_core:
            self.stats_source = "flashscore"
        else:
            self.stats_source = None
        if self.stats_source:
            data["stats_source"] = self.stats_source
        return data

    # ------------------------------------------------------------ lineups / meta / static
    def livescore_lineups(self):
        if self.ls_lineups or not self.ls_id:
            return self.ls_lineups
        try:
            self.ls_lineups = sb.call(sb.LIVESCORE, livescore_api.lineups, self.ls_id, timeout=8) or {}
            if self.ls_lineups:
                self.log("[EXT] livescore lineups loaded")
        except Exception as e:
            self.log(f"[EXT] livescore lineups err: {repr(e)[:140]}")
        return self.ls_lineups

    @property
    def live_source(self):
        return "flashscore" if (self.fs_driven and self.fs_id) else "browser"

    def meta(self, base_row):
        return {
            "match_id": self.mid,
            "sport": base_row.get("Sport", "football"),
            "start_time": self.start_ts or "",
            "team_a": base_row.get("Team A", ""),
            "team_b": base_row.get("Team B", ""),
            "team_a_id": base_row.get("Team A ID", ""),
            "team_b_id": base_row.get("Team B ID", ""),
            "country": self.country,
            "league": self.league,
            "coverage_level": self.coverage.get("lmtsupport"),
            "live_source": self.live_source,
            "flashscore_id": self.fs_id or "",
            "livescore_id": self.ls_id or "",
        }

    def static_fields(self):
        return {
            "coverage_level": self.coverage.get("lmtsupport"),
            "live_source": self.live_source,
            "score_source": self.score_source if self.fs_driven else "browser",
            "flashscore_id": self.fs_id or "N/A",
            "livescore_id": self.ls_id or "N/A",
        }
