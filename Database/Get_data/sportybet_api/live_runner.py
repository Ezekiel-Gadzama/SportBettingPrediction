"""API-only live snapshot runner — no Chrome, no Selenium.

Replaces `scrape_live_match.py`'s data collection with:

  * factsCenter/event  — called ONCE at start (teams, initial clock/score, and a
                         full initial market snapshot; the endpoint rate-limits
                         aggressive polling, and the real page calls it once too)
  * gismo (Sportradar) — polled directly like the LMT widget does:
                         match_timelinedelta      every 4 s   (events, situation, ball target)
                         match_detailsextended    every 11 s  (team stats)
                         stats_match_situation    every 11 s  (time/dangerous series)
                         match_info               every 5 s   (clock status, score)
                         match_markets            every 8 s   (win_prob proxy: 1x2 probability)
                         stats_match_form / team_lastx / versusrecent / lineups at start
  * odds_socket         — the page's own EIO3 socket GROUP subscription for live
                         odds (change-driven; arrives ~0.5-2 s after the change).
  * flashscore_api      — plain HTTP.  When gismo has no live score for the match
                         (coverage.inlivescore false, lmtsupport 2 or 1) it drives
                         score / clock / period / events / core stats.  For every
                         match it adds the stats gismo lacks (xG, big chances,
                         passes, tackles ...) without overwriting gismo columns.
  * livescore_api       — plain HTTP lineups when gismo has none, and backup
                         live source when FlashScore is missing.
  * sportradar_ws       — Sportradar widget websocket (level 3/4 score/clock).
  * flashscore_push     — fsdatacentre push when fs_id is known (often faster
                         than dc_1 poll for level 1/2).
  * msport_socket       — MSport NG status GROUP push (sr:match id).
  * mozzart_socket      — MozzartBet NG liveroom push (betradar id).
  * betway_socket       — BetWay NG SignalR scoreboard (tertiary score/clock).
  * goal_socket         — Goal.com MATCH_GOAL / MATCH_PERIOD (+ optional REST refresh).
  * winline_socket      — Winline data_ng binary push (tertiary score/clock).
  * betgenius           — SportyBet live-list score/clock/period for a match
                         with no gismo / FlashScore / LiveScore live state.
                         BET_GENIUS feeds expose no incidents (bgEvent false).

Score / clock / phase follow source_registry level chains; odds stay on the
SportyBet socket only.  See docs/SOURCE_ROUTING.md.

Output (same schema as the browser scraper):
  Database/Data/api_live/football_live_api_long_format_0_<stamp>.csv
  Database/Data/api_live/football_live_api_events_long_format_0_<stamp>.csv
  + static footer block ("# STATIC CONTEXT (per match)" + key,value rows)..

Run:
    python -m Database.Get_data.sportybet_api.live_runner 72759612
    python -m Database.Get_data.sportybet_api.live_runner "https://www.sportybet.com/ng/sport/football/live/.../sr:match:72759612/" --max-seconds 120
    python -m Database.Get_data.sportybet_api.live_runner 72759612 --no-socket   (gismo only, no odds)

Threads
-------
The main thread writes one row per second from the latest state and never waits
for the network.  Each source is polled by its own thread (_start_lanes), DuckDB
is written by one writer thread (runner_threads.DbWriter), and the odds socket
has its own thread.  Poll methods hold self.state except during requests (_net).

Notes
-----
* Ball position: the API uses the `ballcoordinates` TARGET (head of the list,
  X/Y 0-100 -> ball_x=X*5.2, ball_y=Y*2.92; pct = X/Y). The DOM value was an
  animated in-between position; the user accepted the API target.
* latest_event_*: derived from the latest match_timeline event (no duplication
  with the events CSV which uses a per-occurrence Counter).
* win_prob_*: gismo match_markets 1x2 outcome probability * 100 rounded.
* recent_form: reconstructed from stats_team_lastx matches (byte-identical to
  the DOM footer text; see api_data.recent_form_text).
* missing: possession only when gismo has stat 110; lineups only when coverage
  has them (Championship); h2h text is the headline counts only.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from Database.Get_data.sportybet_api import api_data
from Database.Get_data.sportybet_api import betgenius
from Database.Get_data.sportybet_api import flashscore_api
from Database.Get_data.sportybet_api import livescore_api
from Database.Get_data.sportybet_api import lineup_norm
from Database.Get_data.sportybet_api import odds_socket as sbs
from Database.Get_data.sportybet_api import source_breaker as sb
from Database.Get_data.sportybet_api import live_fallback as lf
from Database.Get_data.sportybet_api import match_discovery as mdisc
from Database.Get_data.sportybet_api import msport_api
from Database.Get_data.sportybet_api import msport_socket
from Database.Get_data.sportybet_api import mozzart_socket
from Database.Get_data.sportybet_api import source_registry as reg
from Database.Get_data.sportybet_api import sportradar_ws
from Database.Get_data.sportybet_api import flashscore_push
from Database.Get_data.sportybet_api import betway_socket
from Database.Get_data.sportybet_api import goal_api
from Database.Get_data.sportybet_api import goal_socket
from Database.Get_data.sportybet_api import winline_socket
from Database.Get_data.sportybet_api import source_chaos as chaos
from Database.Get_data.sportybet_api.net_quality import NetMonitor
from Database.Get_data.sportybet_api.runner_threads import DbWriter, LaneStop, StateLock, Timing

DATA_DIR = ROOT / "Database" / "Data" / "api_live"
GISMO_TIMEOUT = 10                  # s; the polls repeat every few seconds anyway
FORM_RETRY = 900                    # s before asking a form/h2h fallback again that answered

EVENTS_FIELDS = ["Sport", "Match ID", "Team A", "Team B", "Start Time",
                 "event_minute", "event_type", "event_team",
                 "ball_x", "ball_y", "ball_x_pct", "ball_y_pct", "Timestamp"]


def parse_match_id(ref: str) -> str:
    s = str(ref)
    m = re.search(r"sr:match:(\d+)", s) or re.search(r"(\d{5,})", s)
    if not m:
        raise ValueError(f"cannot extract match id from {ref!r}")
    return m.group(1)


def generate_team_id(team_name, digits=15):
    """Same hash as UI_webscraping/General_Scraping/scrape_data.generate_team_id."""
    h = hashlib.sha256(str(team_name).strip().lower().encode("utf-8")).hexdigest()[:digits]
    return str(int(h, 16)).zfill(digits)[-digits:]


def _parse_played_seconds(s):
    try:
        mm, ss = str(s).split(":", 1)
        return int(mm) * 60 + int(float(ss))
    except Exception:
        return None


class _OddsThread(threading.Thread):
    """Runs SportyBetSocket.updates() and fills shared `markets` dict.

    The odds topic embeds the match state flag: ``m=3`` prematch / ``m=1`` live
    (see odds_socket.odds_topic_from_event).  The factsCenter event is fetched
    only once at start and at kickoff can still say status=0 ("Not start"), so
    subscribing purely from it would leave the socket on the prematch topic for
    the whole match (no pushes).  We therefore take a ``live_fn`` and
    re-subscribe on the live topic as soon as the scraper sees the match live
    (gismo match_info ``matchstatus == "live"`` / timeinfo.running).
    """

    def __init__(self, event, markets, lock, logger=None, account_id=None,
                 live_fn=None):
        super().__init__(daemon=True)
        self.event = event
        self.markets = markets
        self.lock = lock
        self.logger = logger or (lambda m: None)
        self.stop_evt = threading.Event()
        self.err = None
        self.live_fn = live_fn
        self._resub = threading.Event()
        # a refused handshake (HTTP 403) stops the attempts of all runners for a while
        self.sock = sbs.SportyBetSocket(
            account_id=account_id, logger=self.logger,
            may_connect=lambda: sb.allow(sb.SOCKET),
            on_connect_error=lambda err: sb.is_refusal(err) and sb.failure(sb.SOCKET, err))
        self._connects = 0
        live = bool(live_fn()) if live_fn is not None else None
        self.sock.subscribe_match(event, include_status=True, live=live)
        self.subscribed_live = live is True
        self.logger(f"odds socket subscribe: live={live} "
                    f"topics={len(self.sock.topics)}")

    def _resubscribe_live(self, live=True):
        """Drop the prematch topics and subscribe to the live (m=1) feed."""
        self.sock.topics.clear()
        self.sock.close()                       # updates() reconnects next call
        self.sock.subscribe_match(self.event, include_status=True, live=live)
        self.subscribed_live = live
        self.logger("odds socket: match is live -> resubscribed m=1" if live
                    else "odds socket: resubscribed m=3 (not live yet)")

    def request_resubscribe(self, event=None):
        """Ask the socket thread to resubscribe (closing a socket can take seconds)."""
        if event is not None:
            self.event = event
        self._resub.set()

    def run(self):
        try:
            while not self.stop_evt.is_set():
                # max_seconds=1 -> return control to check live_fn even when the
                # subscription is silent (e.g. still on the prematch topic).
                for upd in self.sock.updates(max_seconds=1.0, stop_event=self.stop_evt):
                    if (not self.subscribed_live and self.live_fn is not None
                            and self.live_fn()):
                        self._resubscribe_live()
                    with self.lock:
                        self.markets[upd["market_key"]] = upd
                if self.sock.stats["connects"] != self._connects:
                    self._connects = self.sock.stats["connects"]
                    sb.success(sb.SOCKET)
                if self._resub.is_set() and not self.stop_evt.is_set():
                    self._resub.clear()
                    if sb.blocked(sb.SOCKET):
                        continue            # keep the open connection: a new one is not allowed now
                    self._resubscribe_live(live=bool(self.live_fn and self.live_fn()))
                if (not self.subscribed_live and self.live_fn is not None
                        and self.live_fn() and not self.stop_evt.is_set()):
                    self._resubscribe_live()
        except Exception as e:  # noqa
            self.err = repr(e)[:300]
            self.logger("odds socket thread error:", self.err)

    def stop(self):
        self.stop_evt.set()
        try:
            self.sock.close()
        except Exception:
            pass


class ApiLiveScraper:
    """API-only live snapshot runner for one match."""

    def __init__(self, match_ref, *, out_dir=None, tick=1.0, verbose=True,
                 socket_enabled=True, also_snapshot=False):
        self.mid = parse_match_id(match_ref)
        self.out_dir = Path(out_dir) if out_dir else DATA_DIR
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.tick = tick
        self.verbose = verbose
        self.socket_enabled = socket_enabled
        self.also_snapshot = also_snapshot

        self.event = None
        self.token = None
        self.match_info = None          # gismo match_info.match dict
        self.team_uid = {"home": None, "away": None}
        self.teams_for_keys = {"home": "", "away": ""}   # factsCenter names (odds keys)
        self.base = {}
        self.finished = False
        self.status_name = ""
        self.period = "1st"
        # True once the match has been seen live (gismo matchstatus=="live" /
        # timeinfo.running, or factsCenter status!=0).  Latched: halftime or FT
        # must not flip it back.  Used by _OddsThread to rebuild the socket
        # topic with m=1 when the kickoff-time event still said status=0.
        self.is_live = False
        self._saw_live = False
        self._saw_live_at = None
        self._gismo_live = False

        self.clock_anchor_sec = None
        self.clock_anchor_wall = None
        self._was_halftime = False
        self._seen_second_half = False
        # wall timestamp of the first moment gismo confirmed the match is live
        # (used to start a delayed-kickoff clock at 0:00)
        self._kickoff_wall = None
        self._clock_last_sec = 0
        self._fc_score = None          # last SportyBet setScore, used as a confirming source
        self._score_hold_key = None
        # gismo feeds that returned a gismo-level "exception" for this match
        # (e.g. stats_match_situation -> 'No situations for the specified matchid.')
        # are logged once and then skipped.
        self._feed_dead = set()

        self.stats_src = {}
        self.sit_data = None
        self.stats = {}
        self.situation = {}
        self.latest_ev = {}
        self.ball_csv = {}
        self.win_prob = {}
        self.form_pct = {}
        self.recent_form = {}
        self.lineups = {}
        self.h2h_matches = []
        self.h2h_text = ""

        # External (browser-free) sources.  fs_driven: gismo has no live score
        # for this match (lmtsupport < 3 and coverage.inlivescore false), so
        # FlashScore drives score / clock / period / events / core stats.
        # Otherwise FlashScore only adds stats gismo does not have (xG ...).
        self.coverage = {}
        self.fs_driven = False
        self.fs_id = None
        self.fs_core = {}
        self.fs_stats = {}
        self.fs_seen_incidents = set()
        self.fs_latest_ev = {}
        self.stats_source = None
        self.score_source = "gismo"
        self.ls_id = None
        self.ext_lineups = {}
        self.ext_lineup_source = None
        self.ext_detail = {}
        self.ht_score_home = None
        self.ht_score_away = None
        self.form_source = None
        # LiveScore is the backup live source for fs_driven matches; live_src is
        # whichever external source currently drives the live state.
        self.ls_core = {}
        self.ls_stats = {}
        self.ms_core = {}
        self.mz_core = {}
        self.bw_core = {}
        self.wl_core = {}
        self.goal_core = {}
        self.goal_id = None
        self.sr_ws_core = {}
        self.fs_push_core = {}
        self.live_src = None
        self._score_driver = None
        self.live_srcs_used = []
        self._ws_threads = []
        self._sporty_ev = None
        self._sporty_label = None
        self.fs_fails = 0
        self.ls_fails = 0
        self._fs_behind_since = None
        self.ext_event_keys = []
        self._meta_sig = None

        self.events_by_id = {}
        self.timeline_sorted = []
        self.seen_counts = Counter()

        self.markets = {}
        self.lock = threading.Lock()        # self.markets (shared with the odds socket)
        self.odds_thread = None
        self._odds_now = {}
        self._x12_carry = {}                # last non-null 1x2_* implied probs for forward-fill
        self._last_emit_score = None        # monotonic match_score in snapshot rows

        self.state = StateLock()            # everything else the poll threads change
        self._stop = threading.Event()
        self._lanes = []
        self.timing = Timing(self.log)
        self.net = NetMonitor(self.log)     # recording quality columns, not match data
        self._row_span = None               # (first, last) row time
        self._token_at = 0.0                # last mid-match token renewal
        self._renewing = False
        # SportyBet is asked once at the start, later only for a reason (live_fallback.py)
        self.need = lf.Spacing()
        self.overdue = lf.Overdue()
        self.sb_http = Counter()            # HTTP requests sent to SportyBet, by endpoint
        self.sb_refused = 0
        self._sporty_at = 0.0               # when SportyBet's last answer was fetched
        self._sporty_sig = None
        self._behind_at = None              # FlashScore shows a later phase than gismo since
        self._differ_at = None              # sources disagree about the score since
        self._goal_seen = None              # (score after the newest external goal event, time)
        self._overruled = None              # score of the driving source that was found wrong
        self._stuck_status = None           # status of the driving source that was found stale
        self._ok_at = {}                    # source -> time of its last valid live answer
        # gismo fallback of level 3/4 matches: while gismo_lost, fs_driven is on and
        # FlashScore / LiveScore drive the match as they do for level 1/2
        self.gismo_base = True              # gismo is this match's own live source
        self.gismo_lost = False
        self._gismo_ever = False
        self._fell_back = False
        self._back_n = 0
        self._lost_minute = 0
        self._switched_at = 0.0
        self._lower = None                  # (lower score, since) reported after a switch
        self._next_lookup = self._next_confirm = 0.0
        self._core_retry = {}
        self.book = lf.EventBook()
        self._form_asked = {}               # source -> time its form/h2h fallback last answered

        self.snap_path = None
        self.events_path = None
        self.columns = []
        self.rows_written = 0
        self._last_snap_ts = -1
        self.events_written = 0
        self.row_log = []
        self._notes = {}

    # ------------------------------------------------------------ helpers
    _log_lock = None  # set on first log() — one line per print across threads

    def log(self, *a):
        if not self.verbose:
            return
        cls = type(self)
        if cls._log_lock is None:
            import threading
            cls._log_lock = threading.Lock()
        with cls._log_lock:
            print("[API-SCRAPE]", *a, flush=True)

    # ------------------------------------------------------------ static setup
    def _g(self, feed):
        """gismo call that never kills the run (some matches lack a feed).

        A gismo-level exception doc (e.g. stats_match_situation ->
        'No situations for the specified matchid.') means the feed is not
        available for this match: log it once and skip the feed from then on
        instead of retrying/logging every few seconds.  Transient errors are
        still logged on every attempt.
        """
        if feed in self._feed_dead and time.time() < self._core_retry.get(feed, float("inf")):
            return {}
        used = self.token
        try:
            out = self._gismo(api_data.gismo, feed, self.mid, self.token, timeout=GISMO_TIMEOUT) or {}
            self._feed_dead.discard(feed)
            return out
        except sb.CoolingDown:
            return {}
        except Exception as e:
            msg = str(e)
            if "unauthorized" in msg.lower() and self._renew_token(used):
                return {}                           # the next poll uses the new token
            if "exception" in msg.lower():          # gismo exception doc
                self._feed_dead.add(feed)
                if feed in ("match_info", "match_timelinedelta"):       # the live feeds: look again
                    self._core_retry[feed] = time.time() + 300
                self.log(f"gismo {feed}: feed unavailable for this match "
                         f"(logged once, now skipped): {msg[:140]}")
            else:
                self.log("gismo", feed, "err:", repr(e)[:120])
            return {}

    def _gismo(self, fn, *args, **kwargs):
        """A gismo request through the shared breaker: after confirmed refusals all
        runners stop together and one probes.  An answer like "no data for this match"
        is no failure of gismo; neither is a timeout while this PC's network is not good."""
        def go():
            if chaos.lane_disabled(reg.GISMO):
                raise sb.CoolingDown("gismo chaos-disabled")
            if not sb.allow(sb.GISMO):
                raise sb.CoolingDown("gismo cooling down")
            try:
                out = fn(*args, **kwargs)
            except Exception as e:
                if "gismo" in str(e) and "exception" in str(e):
                    sb.success(sb.GISMO)
                elif "HTTP" in str(e) or self.net.columns().get("net_status") == "good":
                    sb.failure(sb.GISMO, e)
                raise
            sb.success(sb.GISMO)
            return out
        return self._net("gismo", go)

    def _renew_token(self, used):
        """The ~24 h gismo token expired during the match ('Unauthorized feed').

        False when a token renewed moments ago is refused as well: then it is
        the feed that is not allowed, not the token."""
        if self.token != used or self._renewing:
            return True
        if time.time() - self._token_at < 120:
            return False
        self._renewing = True
        try:
            tok = self._net("gismo_token", api_data.get_gismo_token, timeout=15)
            if tok == used:
                tok = self._net("gismo_token", api_data.get_gismo_token, force=True, timeout=15)
            self.token = tok
            self._token_at = time.time()
            self.log("gismo token expired -> renewed")
        except Exception as e:
            self.log("gismo token renewal err:", repr(e)[:120])
        finally:
            self._renewing = False
        return True

    def _initial_gismo(self):
        token = self.token
        g = self._g
        self.match_info = g("match_info").get("match") or {}
        mi = self.match_info
        teams = mi.get("teams") or {}
        for side in ("home", "away"):
            t = teams.get(side) or {}
            self.team_uid[side] = t.get("uid")
            short = t.get("name") or ""
            if not self.base.get("Team A"):
                self.base["Team A"] = (teams.get("home") or {}).get("name") or self.teams_for_keys["home"]
                self.base["Team B"] = (teams.get("away") or {}).get("name") or self.teams_for_keys["away"]
                self.base["Team A ID"] = generate_team_id(self.base["Team A"])
                self.base["Team B ID"] = generate_team_id(self.base["Team B"])
        tl = g("match_timeline") or {}
        for e in tl.get("events") or []:
            if e.get("_id"):
                self.events_by_id[e["_id"]] = e
        self._sort_timeline()
        self.stats_src = g("match_detailsextended") or {}
        self.sit_data = g("stats_match_situation") or {}
        fm = g("stats_match_form") or {}
        self._apply_form(fm)
        self._refresh_win_prob(g("match_markets") or {})
        self.lineups = api_data.parse_lineups(g("match_lineup"), g("match_squads"))
        try:
            vh = self._gismo(api_data.gismo_versusrecent, self.team_uid["home"],
                           self.team_uid["away"], token, timeout=GISMO_TIMEOUT)
            self.h2h_matches = []
            for m in vh.get("matches") or []:
                if str(m.get("_id")) == str(self.mid):
                    continue
                self.h2h_matches.append({
                    "id": m.get("_id"), "date": (m.get("time") or {}).get("date"),
                    "home": ((m.get("teams") or {}).get("home") or {}).get("name"),
                    "away": ((m.get("teams") or {}).get("away") or {}).get("name"),
                    "home_score": (m.get("result") or {}).get("home"),
                    "away_score": (m.get("result") or {}).get("away"),
                    "winner": (m.get("result") or {}).get("winner"),
                })
            self.h2h_text = api_data.h2h_summary_text(self.h2h_matches, self.team_uid["home"])
            self._refresh_recent_form(token)
        except Exception as e:
            self.log("h2h/recent_form initial error", repr(e)[:160])

    def _apply_form(self, fm):
        teams = (fm or {}).get("teams") or {}
        try:
            for side, key in (("home", "home_form_pct"), ("away", "away_form_pct")):
                p = api_data.form_pct((teams.get(side) or {}).get("form"))
                if p is not None:       # fewer than 5 matches: keep the fallback's value
                    self.form_pct[key] = f"{p}%"
        except Exception:
            pass

    def _refresh_win_prob(self, mm):
        try:
            w = api_data.win_prob_proxy(mm)
            if w:
                self.win_prob = w
        except Exception:
            pass

    def _refresh_recent_form(self, token):
        try:
            lh = self._gismo(api_data.gismo_team_lastx, self.team_uid["home"], token,
                           timeout=GISMO_TIMEOUT)
            la = self._gismo(api_data.gismo_team_lastx, self.team_uid["away"], token,
                           timeout=GISMO_TIMEOUT)
            new = {
                "home_recent_form": api_data.recent_form_text(
                    lh, self.team_uid["home"], self.mid, self.form_pct.get("home_form_pct")),
                "away_recent_form": api_data.recent_form_text(
                    la, self.team_uid["away"], self.mid, self.form_pct.get("away_form_pct")),
            }
            self.recent_form = {**(self.recent_form or {}), **{k: v for k, v in new.items() if v}}
        except Exception as e:
            self.log("recent_form refresh error", repr(e)[:160])

    def _sort_timeline(self):
        self.timeline_sorted = sorted(self.events_by_id.values(),
                                      key=lambda e: (e.get("uts") or 0, e.get("time") or 0))

    def _merge_events(self, evs):
        changed = False
        for e in evs or []:
            eid = e.get("_id")
            if not eid:
                continue
            old = self.events_by_id.get(eid)
            if old is None or (e.get("updated_uts") or 0) >= (old.get("updated_uts") or 0):
                if old != e:
                    self.events_by_id[eid] = e
                    changed = True
        if changed:
            self._sort_timeline()
        return changed

    def _merge_fs_stats(self, stats):
        """Add FlashScore stats to the gismo stats without duplicating a column.

        gismo wins every column it has; FlashScore fills the core columns gismo
        lacks (all of them for lmtsupport 2, possession for many level-3
        matches) and adds the stats gismo never has (xG, big chances, passes,
        tackles ...).  stats_source says who counted the core stats, since the
        two providers' counts differ slightly for the same match.
        """
        core = flashscore_api.core_stat_columns()
        gismo_core = any(k in core for k in stats)
        fs_core = False
        ext, ext_name = self.fs_stats, "flashscore"
        if not ext and self.fs_driven and self.ls_stats:
            ext, ext_name = self.ls_stats, "livescore"
        for k, v in (ext or {}).items():
            if k in stats and not self.gismo_lost:      # lost: gismo's counts stand still
                continue
            stats[k] = v
            fs_core = fs_core or k in core
        if gismo_core and fs_core:
            self.stats_source = f"gismo+{ext_name}"
        elif gismo_core:
            self.stats_source = "gismo"
        elif fs_core:
            self.stats_source = ext_name
        else:
            self.stats_source = None

    def _update_derived(self):
        stats = api_data.parse_stats(self.stats_src)
        self._merge_fs_stats(stats)
        try:
            der = api_data.derive_situation_metrics(self.sit_data, stats)
            der.update(api_data.derive_conversion_rates(self.score[0], self.score[1], stats))
            stats.update(der)
        except Exception:
            pass
        self.stats = stats
        evs = self.timeline_sorted
        self.situation = api_data.parse_situation(evs)
        self.latest_ev = api_data.latest_event(evs) or self.fs_latest_ev
        self.ball_csv = api_data.ball_csv_from_target(evs)

    # ------------------------------------------------------------ clock
    def _init_clock(self):
        ps = self.event.get("playedSeconds")
        sec = _parse_played_seconds(ps)
        if sec is None:
            sec = 0
        self.clock_anchor_sec = sec
        self.clock_anchor_wall = time.time()
        ms = str(self.event.get("matchStatus") or "").upper()
        self.period = "2nd" if ms in ("H2", "2ND", "FT", "AET", "PEN", "ENDED", "END",
                                      "FINISHED", "AFTER EXTRA TIME", "AFTER PENALTIES") else "1st"
        self._seen_second_half = self.period == "2nd"
        self.status_name = ms
        # Same rule as odds_socket.odds_topic_from_event: status "0" is
        # prematch; anything else is live.
        self.is_live = str(self.event.get("status")) not in ("0", "None", "")

    STATUS_PERIOD = {"1st half": "1st", "halftime": "1st", "2nd half": "2nd",
                     "ended": "2nd", "finished": "2nd", "after extra time": "2nd",
                     "after penalties": "2nd", "interrupted": None}

    def _apply_match_info(self):
        if self.fs_driven and self.live_src:
            return      # gismo has no live state; FlashScore/LiveScore/SportyBet drive it
        m = self.match_info or {}
        st = m.get("status") or {}
        name = (st.get("name") or "").strip()
        low = name.lower()
        tinfo = m.get("timeinfo") or {}
        # Match over / not played: detect this before the score-driver guard.
        # A push source can keep reporting the final state and stay "fresh",
        # which hides gismo's Ended status and stops the scraper from ever
        # finishing (Forest Green 72740992: stuck at 90:0 long after FT).
        if low in ("ended", "finished", "after extra time", "after penalties", "match finished") \
                or low in ("postponed", "cancelled", "abandoned", "suspended", "deleted",
                           "match abandoned", "match postponed", "match cancelled") \
                or tinfo.get("ended") or m.get("matchstatus") in ("recentlyended", "ended"):
            self.finished = True
            self.period = "2nd"
            self.status_name = name
            return
        if (not self.fs_driven and self._score_driver
                and self._score_driver not in (reg.GISMO, None)
                and self._fresh(self._score_driver)):
            return      # a higher-priority push source is driving score/clock
        proposed = self._gismo_score()
        if proposed is not None and proposed != self._overruled:
            self._overruled = None
            self._consider_score(proposed, "gismo")
        # Latch "live" as soon as gismo confirms it (the factsCenter event is
        # only fetched once at start and may still be status=0 at kickoff).
        if (str(m.get("matchstatus") or "").lower() == "live"
                or bool(tinfo.get("running"))
                or low in ("1st half", "halftime", "half time", "2nd half",
                           "extra time", "penalties", "interrupted")):
            self.is_live = True
            self._gismo_live = True
            if not self._saw_live:
                self._saw_live = True
                self._saw_live_at = time.time()
        if low == self._stuck_status:
            return      # SportyBet showed that the match has moved on; gismo has not noticed yet
        self._stuck_status = None
        if self._seen_second_half and lf.phase_of(low) in ("1st", "ht"):
            return      # lagging after a source switch: never take the match back
        self.status_name = name
        if "2nd half" in low:
            self.period = "2nd"
            if not self._seen_second_half:
                # second half just started -> clock restarts at 45:00
                self.clock_anchor_sec = 45 * 60
                self.clock_anchor_wall = time.time()
                try:        # gismo was away when it started: its own clock is the better one
                    if self._fell_back and float(tinfo.get("played")) > 46 * 60:
                        self.clock_anchor_sec = float(tinfo["played"])
                except (TypeError, ValueError):
                    pass
            self._seen_second_half = True
            self._was_halftime = False
        elif "1st half" in low:
            self.period = "1st"
        elif "half" in low and "extra" not in low:
            # Halftime: the page's clock sits at 45:00
            self.period = "1st"
            self._was_halftime = True
        # Mid-match join in the 1st half: gismo timeinfo.started is the real
        # kickoff epoch -> anchor the clock to it (the factsCenter playedSeconds
        # anchor can be ~10-20 s behind).  2nd half is handled by the 45:00 reset.
        if not self.finished and self.is_live and "1st half" in low:
            started = self._gismo_kickoff(tinfo, time.time())
            if started is not None:
                self.clock_anchor_sec = 0
                self.clock_anchor_wall = started
        # Clock: free-run by wall time from the initial factsCenter anchor.
        # We deliberately do NOT re-anchor to gismo timeinfo.played - it is
        # served from a cache in staircase steps and briefly lags/stalls, which
        # made the clock drift behind the browser's.  The only correction we
        # apply is the delayed-kickoff case: if the scraper started while
        # factsCenter still showed pre-match (playedSeconds 0/empty), start the
        # clock at 0:00 the first moment gismo confirms the match is live.
        if (not self.finished and self.is_live and self._kickoff_wall is None
                and self.clock_anchor_sec in (None, 0)):
            self._ensure_kickoff_clock(tinfo)

    def _ensure_kickoff_clock(self, tinfo=None):
        """Anchor a delayed kickoff at 0:00.  Never free-run from scraper start:
        factsCenter/live-list can flip is_live before this re-anchor, which made
        the recorded clock jump by minutes then snap back (Maritimo 1:58 -> 0:00,
        Al Ahly 4:19 -> 0:18)."""
        if self._kickoff_wall is not None or self.finished:
            return
        if self.fs_driven and self.live_src:
            return
        if self.clock_anchor_sec not in (None, 0):
            # mid-match join: keep the playedSeconds anchor
            self._kickoff_wall = self.clock_anchor_wall or time.time()
            return
        now_ts = time.time()
        tinfo = tinfo if tinfo is not None else ((self.match_info or {}).get("timeinfo") or {})
        started = self._gismo_kickoff(tinfo, now_ts)
        # played missing + started already minutes ago is the scheduled time, not
        # a real kickoff; anchoring there jumps the clock ahead at 0:00.
        if started is not None:
            try:
                played = float(tinfo.get("played"))
            except (TypeError, ValueError):
                played = None
            if played is None and (now_ts - started) > 90:
                started = None
        wall = started if started is not None else now_ts
        self.clock_anchor_sec = 0
        self.clock_anchor_wall = wall
        self._kickoff_wall = wall

    def _gismo_score(self):
        """gismo's current score.  match_info.result can lag the timeline by minutes
        (73576824: goal at 11' in match_timeline, result still 0:0 at 17')."""
        res = (self.match_info or {}).get("result") or {}
        try:
            out = (int(res.get("home")), int(res.get("away")))
        except (TypeError, ValueError):
            out = None
        tl = self._timeline_score()
        return tl if tl and (out is None or sum(tl) > sum(out)) else out

    def _hold_lower(self, new):
        """After a source switch the new source may lag: a lower score must be
        reported for 90 s before it is taken as a correction."""
        now = time.time()
        if now - self._switched_at > 600 or (new[0] >= self.score[0] and new[1] >= self.score[1]):
            self._lower = None
            return False
        if self._lower is None or self._lower[0] != new:
            self._lower = (new, now)
            self.log(f"score hold {self.score[0]}:{self.score[1]}: lower {new[0]}:{new[1]} after a source switch")
        return now - self._lower[1] < 90

    def _ext_score(self, new):
        """Score from the driving external source."""
        if new == self._overruled:
            return
        self._overruled = None
        if not self._hold_lower(new):
            self.score = new

    def _timeline_score(self):
        """Score of the latest gismo timeline event that carries a result.

        'Possible goal' carries a speculative result (El Qanah 73463810: 0:1 at
        11' with no Goal event) and must not move the stored score.
        """
        for e in reversed(self.timeline_sorted):
            name = str(e.get("name") or e.get("type") or "").strip().lower()
            if name.startswith("possible "):
                continue
            r = e.get("result")
            if isinstance(r, dict) and r.get("home") is not None and r.get("away") is not None:
                try:
                    return int(r["home"]), int(r["away"])
                except (TypeError, ValueError):
                    return None
        return None

    def _has_goal_result(self, score):
        want = (int(score[0]), int(score[1]))
        for e in self.timeline_sorted:
            name = str(e.get("name") or e.get("type") or "").strip().lower()
            if name.startswith("possible "):
                continue
            if name not in ("goal", "own goal", "penalty"):
                continue
            r = e.get("result")
            if isinstance(r, dict) and r.get("home") is not None and r.get("away") is not None:
                try:
                    if (int(r["home"]), int(r["away"])) == want:
                        return True
                except (TypeError, ValueError):
                    continue
        return False

    def _second_source_confirms(self, new):
        """True when an independent live score agrees.  SportyBet can echo gismo,
        so factsCenter only confirms when gismo is not covering this match."""
        want = (int(new[0]), int(new[1]))
        if not self._gismo_live and self._fc_score == want:
            return True
        for c in (self.fs_core, self.ls_core, self.fs_push_core,
                  self.ms_core, self.mz_core, self.sr_ws_core):
            if isinstance(c, dict) and c.get("score_home") is not None and c.get("score_away") is not None:
                try:
                    if (int(c["score_home"]), int(c["score_away"])) == want:
                        return True
                except (TypeError, ValueError):
                    continue
        return False

    def _consider_score(self, new, source):
        """Advance only with a Goal event or a second source; always apply a correction."""
        try:
            new = (int(new[0]), int(new[1]))
        except (TypeError, ValueError, IndexError):
            return
        old = getattr(self, "score", None) or (0, 0)
        if new == old:
            return
        advancing = new[0] >= old[0] and new[1] >= old[1] and sum(new) > sum(old)
        if advancing and not (self._has_goal_result(new) or self._second_source_confirms(new)):
            key = (old, new, source)
            if self._score_hold_key != key:
                self._score_hold_key = key
                self.log(f"score hold {old[0]}:{old[1]} -> {new[0]}:{new[1]} from {source}: "
                         f"no Goal event or second confirming source")
            return
        if not advancing and self._hold_lower(new):
            return
        if not advancing:
            self.log(f"score correction {old[0]}:{old[1]} -> {new[0]}:{new[1]} from {source}")
        self.score = new
        self._score_hold_key = None

    @staticmethod
    def _gismo_kickoff(tinfo, now):
        """gismo timeinfo.started, or None when implausible.  It can be minutes
        late (73576824: started 15:02:56 while played=302 s at 15:05:34 and
        FlashScore kickoff 15:00:19), so it must agree with timeinfo.played."""
        try:
            started = float(tinfo.get("started"))
        except (TypeError, ValueError):
            return None
        if not 0 < now - started < 4 * 3600:
            return None
        try:
            played = float(tinfo.get("played"))
        except (TypeError, ValueError):
            return started
        return started if abs((now - started) - played) <= 90 else None

    def _clock_now(self, now):
        if not self.is_live:
            # delayed kickoff / 'About to start': do not let the wall clock tick
            # before the match has actually started.  After kickoff, never rewind.
            last = getattr(self, "_clock_last_sec", 0) or 0
            if self._saw_live and last:
                return last // 60, last % 60
            self._clock_last_sec = 0
            return 0, 0
        if (self._kickoff_wall is None and self.clock_anchor_sec in (None, 0)
                and not (self.fs_driven and self.live_src)):
            # is_live flipped (factsCenter/live list) before the kickoff anchor:
            # stay at 0:00 rather than ticking minutes from scraper start.
            self._ensure_kickoff_clock()
            if self._kickoff_wall is None:
                self._clock_last_sec = 0
                return 0, 0
        if self._was_halftime or "halftime" in self.status_name.lower():
            sec = 45 * 60
        else:
            sec = self.clock_anchor_sec + (now - self.clock_anchor_wall)
        self._clock_raw_sec = int(sec)   # uncapped, used for match_added_time
        if self.period == "1st":
            sec = min(sec, 45 * 60)
        else:
            sec = min(max(sec, 45 * 60), 90 * 60)
        sec = int(sec)
        # gismo timeinfo.played is served from a cache and can briefly step
        # BACKWARDS (or stall) between 5 s polls.  Never let the emitted match
        # clock regress - keep the highest second we have already shown.
        last = getattr(self, "_clock_last_sec", -1)
        if sec < last:
            sec = last
        self._clock_last_sec = sec
        return sec // 60, sec % 60

    def _match_added_time(self):
        """Mirror the page's DOM clock suffix during stoppage time.

        The browser reads e.g. '45:00 +00:45' -> match_added_time '+00:45'
        (match_minute 45, match_second 0).  We derive the same from gismo
        timeinfo.played overflowing the period end (45:00 / 90:00), falling
        back to our free-running raw clock when gismo has no/None played.
        """
        if self.finished or self._was_halftime:
            return "N/A"
        end = 45 * 60 if self.period == "1st" else 90 * 60
        candidates = []
        tinfo = (self.match_info or {}).get("timeinfo") or {}
        try:
            if tinfo.get("played") not in (None, ""):
                candidates.append(float(tinfo["played"]))
        except (TypeError, ValueError):
            pass
        raw = getattr(self, "_clock_raw_sec", None)
        if isinstance(raw, (int, float)):
            candidates.append(float(raw))
        for psec in candidates:
            extra = int(psec - end)
            if 0 < extra <= 20 * 60:
                return "+%02d:%02d" % (extra // 60, extra % 60)
        return "N/A"

    # ------------------------------------------------------------ csv writing
    def _new_paths(self):
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
        self.snap_path = self.out_dir / f"football_live_api_long_format_0_{stamp}.csv"
        self.events_path = self.out_dir / f"football_live_api_events_long_format_0_{stamp}.csv"

    def _write_row(self, row):
        # DuckDB wide table: dynamic columns are added by LiveDB.insert()
        self.db.insert_snapshot(row)
        self.rows_written += 1

    def _write_new_events(self, now):
        parsed = api_data.parse_timeline(self.timeline_sorted)
        counts = Counter((e["event_minute"], e["event_type"], e["event_team"]) for e in parsed)
        new_rows = []
        # newest-first order like the DOM reader
        seen_so_far = Counter()
        for e in reversed(parsed):
            key = (e["event_minute"], e["event_type"], e["event_team"])
            seen_so_far[key] += 1
            if seen_so_far[key] > self.seen_counts.get(key, 0):
                new_rows.append(e)
        if not new_rows:
            self.seen_counts = counts
            return
        # write in chronological order of the new events
        for e in reversed(new_rows):
            res = {f"{r['home']}:{r['away']}" for raw in self.timeline_sorted
                   if raw.get("team") == e["event_team"] and _e_min_match(raw, e)
                   for r in [raw.get("result")] if isinstance(r, dict) and r.get("home") is not None}
            after = res.pop() if len(res) == 1 else None
            if self.book.absorb("external", e["event_type"], e["event_team"], e["event_minute"], after):
                continue            # written from FlashScore / LiveScore while gismo was lost
            self.book.add("gismo", e["event_type"], e["event_team"], e["event_minute"], after)
            bx = by = bxp = byp = "N/A"
            # prefer the event's own X/Y, else the current API target
            # parse_timeline stores X/Y only as x/y (None for many events)
            src = None
            for raw in self.timeline_sorted:
                if raw.get("name") == e.get("event_type") and raw.get("time") is not None:
                    if _e_min_match(raw, e) and raw.get("X") is not None:
                        src = raw
            if src is not None:
                try:
                    x = float(src.get("X")); y = float(src.get("Y"))
                    bx = round(x * 5.2, 2); by = round(y * 2.92, 2)
                    bxp = round(x, 2); byp = round(y, 2)
                except Exception:
                    src = None
            if src is None and self.ball_csv:
                bx = self.ball_csv.get("ball_x"); by = self.ball_csv.get("ball_y")
                bxp = self.ball_csv.get("ball_x_pct"); byp = self.ball_csv.get("ball_y_pct")
            row = {"event_minute": e["event_minute"],
                   "event_type": e["event_type"], "event_team": e["event_team"],
                   "ball_x": bx, "ball_y": by, "ball_x_pct": bxp, "ball_y_pct": byp,
                   "event_source": "gismo", "Timestamp": int(now - self.t_start)}
            self.db.insert_event(row)
            self.events_written += 1
        self.seen_counts = self.seen_counts | counts

    # ------------------------------------------------------------ odds
    def _seed_markets_from_event(self, ev):
        """Seed `self.markets` from the factsCenter/event initial markets so the
        first rows already have odds (the socket's first push may be seconds
        later).  Socket updates overwrite these entries by market_key."""
        try:
            for m in ev.get("markets") or []:
                mid = str(m.get("id"))
                spec = m.get("specifier") or ""
                key = sbs.market_key_of(mid, spec)
                outs = []
                for o in m.get("outcomes") or []:
                    odds = None
                    try:
                        odds = float(o.get("odds")) if o.get("odds") not in (None, "") else None
                    except (TypeError, ValueError):
                        odds = None
                    outs.append({"outcome_id": o.get("id"), "desc": o.get("desc"), "odds": odds,
                                 "active": bool(o.get("isActive")),
                                 "probability": o.get("probability")})
                seeded = {
                    "market_id": mid, "specifier": spec, "market_key": key,
                    "name": m.get("name"), "group": m.get("group"),
                    "active": m.get("status"), "outcomes": outs,
                    "timestamp_ms": m.get("lastOddsChangeTime"),
                    "source": "factsCenter", "_source": "event",
                }
                with self.lock:
                    self.markets[key] = seeded
        except Exception as e:
            self.log("seed markets err", repr(e)[:160])

    def _odds_probs(self):
        out = {}
        with self.lock:
            markets = list(self.markets.values())
        for mk in markets:
            try:
                a = [o for o in (mk.get("outcomes") or []) if o.get("active") and o.get("odds")]
                if not a:
                    continue
                tot = sum(1.0 / o["odds"] for o in a)
                if tot <= 0:
                    continue
                md = {"id": mk["market_id"], "name": mk.get("name"),
                      "specifier": mk.get("specifier") or None}
                for o in a:
                    ck = api_data.csv_key_for(md, {"desc": o["desc"]},
                                              self.teams_for_keys["home"],
                                              self.teams_for_keys["away"])
                    if ck:
                        out[ck] = round((1.0 / o["odds"]) / tot, 4)
            except Exception:
                continue
        return out

    # ------------------------------------------------------------ build row
    def _build_row(self, now):
        minute, second = self._clock_now(now)
        row = {}   # time-varying fields only (per-match constants live in the meta table)
        ts = int(now - self.t_start)
        if ts <= self._last_snap_ts:
            ts = self._last_snap_ts + 1
        self._last_snap_ts = ts
        row["Timestamp"] = ts
        row["match_minute"] = minute
        row["match_second"] = second
        row["match_period"] = self.period
        row["match_added_time"] = self._match_added_time()
        row["match_finished"] = bool(self.finished)
        row.update(self.stats or {})
        if self.ht_score_home is not None and "ht_score_home" not in row:
            row["ht_score_home"] = self.ht_score_home
        if self.ht_score_away is not None and "ht_score_away" not in row:
            row["ht_score_away"] = self.ht_score_away
        if self.stats_source:
            row["stats_source"] = self.stats_source
        row["score_source"] = (self._sporty_label if self._overruled and self._sporty_label
                               else self.score_source)
        row.update(self.situation or {})
        row.update(self.latest_ev or {})
        row.update(self.ball_csv or {})
        # Always emit win_prob columns (schema consistency across matches): when
        # gismo match_markets has no 1x2 market (e.g. some L2/low-tier matches)
        # the win_prob stays empty and the columns would otherwise never be
        # created in the DuckDB schema.  -1 marks "unavailable" and keeps the
        # column numeric (BIGINT) for live_db._typ (int -> BIGINT).
        for _k in ("win_prob_home", "win_prob_draw", "win_prob_away"):
            row[_k] = (self.win_prob or {}).get(_k, -1)
        self._odds_now = self._odds_probs()
        row.update(self._odds_now)
        for k in ("1x2_home", "1x2_draw", "1x2_away"):
            if row.get(k) is not None:
                self._x12_carry[k] = row[k]
            elif self._x12_carry.get(k) is not None:
                row[k] = self._x12_carry[k]
        # Recording quality, NOT match data - do not use as ML features (net_quality.py)
        row.update(self.net.columns())
        row["src_latency_ms"] = self.timing.recent_median_ms()
        try:
            h, a = int(self.score[0]), int(self.score[1])
        except (TypeError, ValueError, IndexError):
            h = a = None
        if h is not None and a is not None:
            last = self._last_emit_score
            if last is not None and (h + a) < (last[0] + last[1]):
                h, a = last
            else:
                self._last_emit_score = (h, a)
            row["match_score_home"], row["match_score_away"] = h, a
        return row

    _FINISHED_NAMES = {
        "ended", "finished", "ft", "aet", "pen", "after extra time",
        "after penalties", "match finished", "postponed", "cancelled",
        "abandoned", "match abandoned", "match postponed", "match cancelled",
    }

    def _event_has_teams(self, ev):
        if not isinstance(ev, dict):
            return False
        home = ev.get("homeTeamName") or ev.get("home") or ""
        away = ev.get("awayTeamName") or ev.get("away") or ""
        return bool(str(home).strip() and str(away).strip())

    def _event_has_odds_ids(self, ev=None):
        ev = self.event if ev is None else ev
        if not isinstance(ev, dict):
            return False
        sport = ev.get("sport") or {}
        cat = sport.get("category") or ev.get("category") or {}
        tour = cat.get("tournament") or ev.get("tournament") or {}
        return bool(sport.get("id") and cat.get("id") and tour.get("id"))

    def _adopt_sportybet_event(self, ev):
        """Replace a gismo/fallback event with a SportyBet event that has odds ids."""
        if not self._event_has_teams(ev):
            return
        had_ids = self._event_has_odds_ids()
        self.event = ev
        self.teams_for_keys = {
            "home": ev.get("homeTeamName") or self.teams_for_keys.get("home") or "",
            "away": ev.get("awayTeamName") or self.teams_for_keys.get("away") or "",
        }
        self._seed_markets_from_event(ev)
        self._apply_factscenter(ev)
        if (self.odds_thread is not None and self._event_has_odds_ids(ev)
                and not had_ids):
            self.odds_thread.request_resubscribe(ev)
            self.log("odds socket: upgraded SportyBet event ids, resubscribing")

    def _ensure_gismo_token(self):
        if self.token:
            return self.token
        self.token = api_data.get_gismo_token()
        return self.token

    def _event_from_gismo(self):
        """Build a factsCenter-shaped event from gismo match_info (teams/score/status)."""
        try:
            self._ensure_gismo_token()
            data = self._gismo(api_data.gismo, "match_info", self.mid, self.token,
                             timeout=GISMO_TIMEOUT) or {}
        except Exception as e:
            self.log("gismo match_info startup err:", repr(e)[:120])
            return None
        m = data.get("match") or {}
        teams = m.get("teams") or {}
        home = ((teams.get("home") or {}).get("name") or "").strip()
        away = ((teams.get("away") or {}).get("name") or "").strip()
        if not home or not away:
            return None
        self.match_info = m
        res = m.get("result") or {}
        st = m.get("status") or {}
        tinfo = m.get("timeinfo") or {}
        played = None
        try:
            if tinfo.get("played") not in (None, ""):
                sec = int(float(tinfo.get("played")))
                played = f"{sec // 60}:{sec % 60:02d}"
        except (TypeError, ValueError):
            played = None
        live = (str(m.get("matchstatus") or "").lower() == "live"
                or bool(tinfo.get("running")))
        ended = (str(st.get("name") or "").strip().lower() in self._FINISHED_NAMES
                 or bool(tinfo.get("ended"))
                 or str(m.get("matchstatus") or "").lower() in ("ended", "recentlyended"))
        score = "0:0"
        try:
            if res.get("home") is not None and res.get("away") is not None:
                score = f"{int(res['home'])}:{int(res['away'])}"
        except (TypeError, ValueError):
            score = "0:0"
        start_ms = None
        try:
            uts = ((m.get("_dt") or {}).get("uts")
                   or tinfo.get("started"))
            if uts not in (None, ""):
                start_ms = int(float(uts) * (1 if float(uts) > 1e12 else 1000))
        except (TypeError, ValueError):
            start_ms = None
        tour = m.get("_tid") or ((m.get("_utid") and f"sr:tournament:{m.get('_utid')}")
                                 or None)
        if tour and not str(tour).startswith("sr:"):
            tour = f"sr:tournament:{tour}"
        return {
            "eventId": f"sr:match:{self.mid}",
            "homeTeamName": home,
            "awayTeamName": away,
            "setScore": score,
            "playedSeconds": played,
            "matchStatus": st.get("name") or "",
            "status": "3" if ended else ("1" if live else "0"),
            "estimateStartTime": start_ms,
            "sport": {"id": "sr:sport:1",
                      "category": {"tournament": {"id": tour} if tour else {}}},
            "_source": "gismo",
        }

    def _lookup_name_pairs(self, home="", away=""):
        """Gismo short names miss FlashScore ('Madeira' vs 'Maritimo'); also try
        medium names and any SportyBet names already known."""
        pairs = []

        def add(h, a):
            h, a = (h or "").strip(), (a or "").strip()
            if h and a and (h, a) not in pairs:
                pairs.append((h, a))

        add(home, away)
        add(self.teams_for_keys.get("home"), self.teams_for_keys.get("away"))
        add(self.base.get("Team A"), self.base.get("Team B"))
        teams = ((self.match_info or {}).get("teams") or {})
        th, ta = teams.get("home") or {}, teams.get("away") or {}
        add(th.get("mediumname"), ta.get("mediumname"))
        add(th.get("name"), ta.get("name"))
        return pairs

    def _find_flashscore(self, home, away, start):
        best = None
        last_miss = None
        for h, a in self._lookup_name_pairs(home, away):
            ev = flashscore_api.find_match(h, a, start)
            if ev and (best is None or (ev.get("match_score") or 0) > (best.get("match_score") or 0)):
                best = ev
            elif not ev:
                last_miss = getattr(flashscore_api.find_match, "last_miss", None)
        if not best and last_miss:
            self.log("flashscore miss:", last_miss)
        return best

    def _find_livescore(self, home, away, start):
        best = None
        for h, a in self._lookup_name_pairs(home, away):
            ev = livescore_api.find_match(h, a, start)
            if ev:
                best = ev
                break
        return best

    def _enrich_event_from_external(self, ev):
        """Fill score / finished from FlashScore or LiveScore when we already have names."""
        home = ev.get("homeTeamName") or ""
        away = ev.get("awayTeamName") or ""
        start = ev.get("estimateStartTime")
        if not home or not away:
            return ev
        core = None
        src = None
        if not self._blocked(sb.FLASHSCORE):
            try:
                found = self._net("flashscore_lookup", self._find_flashscore, home, away, start)
                if found:
                    self.fs_id = found.get("id") or self.fs_id
                    self.log(f"flashscore match {self.fs_id}: {found.get('home')} v {found.get('away')} "
                             f"({found.get('league')}, name score {found.get('match_score')}) "
                             f"role={'live source' if self.fs_driven else 'extra stats'}")
                    core = self._call(sb.FLASHSCORE, flashscore_api.core, found["id"],
                                   timeout=8, tries=1)
                    src = "flashscore"
            except Exception as e:
                self.log("flashscore startup lookup err:", repr(e)[:120])
        if core is None:
            try:
                found = self._net("livescore_lookup", sb.call, sb.LIVESCORE,
                                  self._find_livescore, home, away, start)
                if found:
                    self.ls_id = found.get("id") or self.ls_id
                    core = self._call(sb.LIVESCORE, livescore_api.core, found["id"], timeout=8)
                    src = "livescore"
            except sb.CoolingDown:
                pass
            except Exception as e:
                self.log("livescore startup lookup err:", repr(e)[:120])
        if not core:
            return ev
        if core.get("score_home") is not None and core.get("score_away") is not None:
            ev["setScore"] = f"{core['score_home']}:{core['score_away']}"
        if core.get("stage"):
            ev["matchStatus"] = core["stage"]
        if core.get("finished"):
            ev["status"] = "3"
            ev["matchStatus"] = ev.get("matchStatus") or "ended"
        elif core.get("status") in (2, 3) or core.get("stage") in (
                "1st half", "halftime", "2nd half"):
            ev["status"] = "1"
        ev["_source"] = ev.get("_source") or src
        self.log(f"startup {src} core: stage={core.get('stage')} "
                 f"score={ev.get('setScore')} finished={core.get('finished')}")
        return ev

    def _initial_event(self):
        """factsCenter/event at start.  SportyBet rate-limits that endpoint per
        IP (bizCode 19411): the shared source_breaker cools it down.  Never
        bypass the breaker and never give up: keep retrying factsCenter, the
        live list, gismo match_info, then FlashScore/LiveScore until team
        names exist, then start the loop.  SportyBet itself is asked at most once
        a minute here."""
        attempt = 0
        asked = 0.0
        err = None
        while True:
            attempt += 1
            if time.time() - asked >= lf.GAP:
                asked = self.need.last = time.time()
                try:
                    ev = self._ask_event("startup", timeout=15)
                    if self._event_has_teams(ev):
                        return ev
                except Exception as e:
                    err = repr(e)[:120]
                ev = self._live_list_item()
                if self._event_has_teams(ev):
                    self.log("factsCenter event unavailable -> using live-list event:", err)
                    return ev
            ev = self._event_from_gismo()
            if self._event_has_teams(ev):
                self.log("factsCenter/live-list unavailable -> using gismo match_info:", err)
                return self._enrich_event_from_external(ev)
            wait = 8 if (self._blocked(sb.FACTSCENTER) or self._blocked(sb.LIVELIST)) else 5
            self.log(f"startup sources unavailable, retry in {wait}s "
                     f"(attempt {attempt}):", err)
            time.sleep(wait)

    def _live_list_item(self):
        """This match's item in SportyBet's live list (the factsCenter fallback)."""
        try:
            return betgenius.live_item(self.mid, self._ask_live_list("startup fallback")[0])
        except sb.CoolingDown:
            self.log("live-list cooling down, skip fallback this attempt")
        except Exception as e:
            self.log("live-list fallback err:", repr(e)[:120])
        return None

    # ------------------------------------------------------------ SportyBet requests
    def _count_http(self, endpoint, why):
        self.sb_http[endpoint] += 1
        self.log(f"[SPORTYBET {datetime.now():%H:%M:%S}] request {sum(self.sb_http.values())} "
                 f"({endpoint}): {why}")

    def _note_refusal(self, e):
        if sb.is_refusal(e) or "19411" in str(e):
            self.sb_refused += 1

    def _ask_event(self, why, timeout=10):
        """factsCenter/event of this match."""
        def go():
            self._count_http("event", why)
            return api_data.factscenter_event(self.mid, timeout=timeout)
        try:
            return self._call(sb.FACTSCENTER, go)
        except Exception as e:
            self._note_refusal(e)
            raise

    def _ask_live_list(self, why):
        """(live list, fetched at): the shared one when another process just read it."""
        t = time.perf_counter()
        sent = []

        def before():
            sent.append(1)
            self._count_http("live list", why)
        ok = False
        try:
            with self.state.released():
                events, at, _ = betgenius.shared_live_events(before_request=before)
            ok = True
        except Exception as e:
            self._note_refusal(e)
            raise
        finally:
            if sent:
                self.timing.add(sb.LIVELIST, time.perf_counter() - t, ok)
        if self._stop.is_set() and threading.current_thread() in self._lanes:
            raise LaneStop
        return events, at

    def _http_text(self):
        parts = ", ".join(f"{k} {n}" for k, n in sorted(self.sb_http.items())) or "none"
        socks = self.odds_thread.sock.stats["connects"] if self.odds_thread is not None else 0
        return f"sportybet requests since start: {parts}, refused {self.sb_refused}, socket connects {socks}"

    # ------------------------------------------------------------ is SportyBet needed?
    def _fresh(self, src, now=None):
        return (now or time.time()) - self._ok_at.get(src, 0) <= lf.SOURCE_FRESH

    def _kickoff_ts(self):
        try:
            v = float((self.event or {}).get("estimateStartTime"))
            return v / 1000 if v > 1e12 else v
        except (TypeError, ValueError):
            return None

    def _sporty_reason(self, now):
        """(kind, text) when SportyBet has to be asked, else None."""
        if self.finished:
            return None
        ko = self._kickoff_ts()
        ph = lf.phase_of(self.status_name, self.period, self.is_live)
        clock = (self.clock_anchor_sec + now - self.clock_anchor_wall
                 if self.is_live and self.clock_anchor_wall is not None else None)
        late = self.overdue.check(now, ph, clock, ko)
        if self.is_live or (ko and now >= ko):
            if self.fs_driven:
                srcs = ["flashscore", "flashscore_push", "livescore", "msport", "mozzart",
                        "betway", "winline", "goal"]
            else:
                srcs = ["sportradar_ws", "gismo", "flashscore", "flashscore_push",
                        "msport", "mozzart", "betway", "winline", "goal", "livescore"]
            last = max([self.t_start] + [v for k, v in self._ok_at.items()
                                         if k != "gismo" or self.gismo_base])     # level 1/2: no live data there
            healthy = any(self._fresh(s, now) for s in srcs) and (
                self.gismo_base and not self.gismo_lost or self.live_src in ("flashscore", "livescore"))
            if not healthy and now - last > lf.SOURCES_LOST:
                return "lost", f"no live source for {now - last:.0f} s"
        late = late or self._phase_behind(now, ph)
        if late:
            return "overdue", late
        if self.is_live:
            differ = self._score_differs(now)
            if differ:
                return "score", differ
        if not self._event_has_odds_ids():
            return "ids", "SportyBet ids for the odds still missing"
        return None

    def _ext_scores(self, now):
        out = {}
        for src, c in (("flashscore", self.fs_core or self.fs_push_core),
                       ("flashscore_push", self.fs_push_core),
                       ("livescore", self.ls_core), ("msport", self.ms_core),
                       ("mozzart", self.mz_core), ("sportradar_ws", self.sr_ws_core),
                       ("betway", self.bw_core), ("winline", self.wl_core),
                       ("goal", self.goal_core)):
            key = src
            if src == "flashscore" and self.fs_push_core and self._fresh("flashscore_push", now):
                key, c = "flashscore_push", self.fs_push_core
            if self._fresh(key, now) and c and c.get("score_home") is not None and c.get("score_away") is not None:
                out[key] = (int(c["score_home"]), int(c["score_away"]))
        return out

    def _phase_behind(self, now, ours):
        """gismo drives, but FlashScore has shown a later phase for SCORE_GRACE."""
        c = self.fs_core or {}
        theirs = lf.phase_of(c.get("stage"), is_live=bool(c.get("stage")), finished=bool(c.get("finished")))
        if (self.fs_driven or not self._fresh("flashscore", now)
                or lf.RANK.get(theirs, 0) <= lf.RANK.get(ours, 7)):
            self._behind_at = None
            return None
        self._behind_at = self._behind_at or now
        if now - self._behind_at <= lf.SCORE_GRACE:
            return None
        return f"flashscore shows {c.get('stage') or theirs}, recorded {ours}"

    def _goal_score(self, now):
        # only for 10 minutes: a goal cancelled by VAR can stay in the incident list
        return self._goal_seen[0] if self._goal_seen and now - self._goal_seen[1] < 600 else None

    def _score_differs(self, now):
        have = self._ext_scores(now)
        if self.gismo_base and not self.gismo_lost and self._fresh("gismo", now) and self._gismo_score():
            have["gismo"] = self._gismo_score()
        goal = self._goal_score(now)
        if goal and sum(goal) > sum(self.score):
            have["goal event"] = goal
        if all(s in (tuple(self.score), self._overruled) for s in have.values()):
            self._differ_at = None
            return None
        self._differ_at = self._differ_at or now
        if now - self._differ_at <= lf.SCORE_GRACE:
            return None
        return "score differs: recorded %d:%d, " % tuple(self.score) + ", ".join(
            f"{k} {s[0]}:{s[1]}" for k, s in have.items())

    def _ask_sportybet(self, kind, why):
        """One spaced fallback request.  Returns (answer changed something, nothing was sent)."""
        ev = at = None
        sent = sum(self.sb_http.values())
        try:
            if kind != "ids":           # one live list serves every match that needs one
                events, at = self._ask_live_list(why)
                ev = betgenius.live_item(self.mid, events)
            if ev is None:              # not live there (not started, ended), or ids + markets wanted
                ev, at = self._ask_event(why), time.time()
        except sb.CoolingDown:
            return False, sum(self.sb_http.values()) == sent
        except Exception as e:
            self.log("sportybet fallback err:", repr(e)[:120])
            return False, False
        if not self._event_has_teams(ev):
            return False, False
        sig = tuple(str(ev.get(k)) for k in ("setScore", "matchStatus", "status", "estimateStartTime"))
        had_ids = self._event_has_odds_ids()
        changed = sig != self._sporty_sig
        self._sporty_sig = sig
        self._apply_sporty_answer(ev, at, kind)
        return changed or had_ids != self._event_has_odds_ids(), False

    def _apply_sporty_answer(self, ev, at, kind):
        if ev.get("estimateStartTime"):
            self.event["estimateStartTime"] = ev["estimateStartTime"]       # moved kickoff
        if not self._event_has_odds_ids() and self._event_has_odds_ids(ev):
            self._adopt_sportybet_event(ev)
        if kind == "ids":
            return
        self._sporty_ev, self._sporty_at = ev, at
        self._sporty_label = betgenius.source_label(ev)
        score = betgenius.parse_score(ev)
        if score:
            self._fc_score = score
        self.log(f"sportybet answer ({kind}): status={ev.get('matchStatus')} score={ev.get('setScore')} "
                 f"clock={ev.get('playedSeconds')}")
        if kind == "score":
            self._settle_score(score)
            return
        if self.fs_driven:
            before = self.live_src
            self._pick_live_source()
            if self.live_src in ("betgenius", "sportybet"):
                if before == self.live_src:         # else applied by the switch
                    self._apply_sporty_live_state(ev)
                if not betgenius.is_finished(ev) or self.finished:
                    return
        self._advance_phase(ev)

    def _advance_phase(self, ev):
        """An overdue change that SportyBet already shows; the score stays the driver's."""
        st = betgenius.parse_state(ev)
        if betgenius.is_finished(ev):
            theirs = "ended"
        elif st is None:
            return
        else:
            theirs = lf.phase_of(st["matchStatus"], st["period"])
        ours = lf.phase_of(self.status_name, self.period, self.is_live)
        if lf.RANK.get(theirs, -1) <= lf.RANK.get(ours, 0):
            return
        self.log(f"sportybet shows {ev.get('matchStatus')}: {ours} -> {theirs}")
        stuck = (self.status_name or "").strip().lower()
        if theirs == "ended":
            self.finished = True
            self.period = "2nd"
        elif st is not None:
            self._apply_sporty_live_state(ev, take_score=False)
        self._stuck_status = stuck
        self._note_source(self._sporty_label)

    def _settle_score(self, score):
        """SportyBet as the third opinion.  It can echo gismo, so it decides only
        together with FlashScore / LiveScore, or when neither of them has the match."""
        if not score or score == tuple(self.score):
            return
        now = time.time()
        ext = self._ext_scores(now)
        if ext and score not in ext.values() and score != self._goal_score(now):
            return
        drv = ext.get(self.live_src) if self.fs_driven else self._gismo_score()
        self.log(f"score {self.score[0]}:{self.score[1]} -> {score[0]}:{score[1]} (SportyBet"
                 f"{' and ' + '/'.join(k for k, v in ext.items() if v == score) if ext else ''})")
        self._overruled = drv if drv != score else None
        self.score = score
        self._differ_at = None
        self._note_source(self._sporty_label)

    # ------------------------------------------------------------ gismo fallback (level 3/4)
    def _learn_coverage(self):
        """Coverage level from the first match_info answer."""
        if not self.match_info:
            return
        self.coverage = cov = self.match_info.get("coverage") or {}
        self._gismo_ever = True
        # level 3+ has gismo live score/events even when inlivescore is false
        self.gismo_base = bool(cov.get("inlivescore") or int(cov.get("lmtsupport") or 0) >= 3)
        # cornersonly: gismo tracks only corner events for this match (no live
        # score or ball), so lmtsupport/inlivescore overstate what it can drive.
        # Without this, the score is pinned to a blind gismo 0:0 while
        # FlashScore / LiveScore / SportyBet already carry the real score
        # (MC Alger 77618878: gismo "1st half" with no result, real score 0:1).
        if self.gismo_base and cov.get("cornersonly"):
            self.gismo_base = False
        if not self.gismo_base:
            self.gismo_lost = False         # it never was the live source
        self.fs_driven = not self.gismo_base or self.gismo_lost

    def _gismo_down(self, why):
        self.gismo_lost = self._fell_back = self.fs_driven = True
        self._back_n = 0
        self._lost_minute = (self._clock_last_sec or 0) // 60
        self._switched_at = time.time()
        self.live_src = None
        self.score_source = "gismo"
        self._next_lookup = 0.0
        self.log(f"gismo lost ({why}) -> FlashScore / LiveScore take over")
        self._pick_live_source()
        self._write_meta()

    def _gismo_back(self):
        self.log(f"gismo is back -> live source {self.live_src} -> gismo")
        self.gismo_lost = self.fs_driven = False
        self._switched_at = time.time()
        self.live_src = None
        self.score_source = "gismo"
        self._stuck_status = self._overruled = None
        tl = self._g("match_timeline")          # what happened meanwhile
        self._merge_events((tl or {}).get("events") or [])
        self._write_meta()

    def _job_watch(self, now):
        """Is gismo still answering?  One slow or failed request is not enough."""
        if self.gismo_base and not self.gismo_lost and not self.finished:
            age = now - max(self._ok_at.get("gismo", 0), self.t_start)
            if age > 45:
                self._gismo_down(f"no valid answer for {age:.0f} s")
            elif age > 15 and self._blocked(sb.GISMO):
                self._gismo_down("shared cooldown after refusals")
        return now + 3

    def _job_sporty_need(self, now):
        why = self._sporty_reason(now)
        if self.need.due(why and why[0], now):
            changed, cooling = self._ask_sportybet(*why)
            self.need.asked(time.time(), changed, cooling)
        return now + 1

    def _startup_already_done(self):
        """True when the match is already finished or in 2nd-half stoppage."""
        if self.finished:
            return True
        name = (self.status_name or "").strip().lower()
        if name in self._FINISHED_NAMES:
            return True
        ms = str((self.event or {}).get("matchStatus") or "").strip().lower()
        if ms in self._FINISHED_NAMES or ms in ("ft", "aet", "pen"):
            return True
        played = _parse_played_seconds((self.event or {}).get("playedSeconds"))
        tinfo = (self.match_info or {}).get("timeinfo") or {}
        try:
            if tinfo.get("played") not in (None, ""):
                played = max(played or 0, int(float(tinfo.get("played"))))
        except (TypeError, ValueError):
            pass
        if self.period == "2nd" and played is not None and played >= 90 * 60:
            return True
        return False

    # ------------------------------------------------------------ poll threads
    def _net(self, source, fn, *args, **kwargs):
        """fn(*args) with the state lock given up, timed under `source`.

        Every network call goes through here, so a slow or dead source delays
        only its own poll thread, never the row loop."""
        with self.state.released():
            t = time.perf_counter()
            ok = False
            try:
                out = fn(*args, **kwargs)
                ok = True
            except sb.CoolingDown:
                t = None            # not called: neither a latency nor a failure
                raise
            finally:
                if t is not None:
                    self.timing.add(source, time.perf_counter() - t, ok)
        if self._stop.is_set() and threading.current_thread() in self._lanes:
            raise LaneStop
        return out

    def _call(self, key, fn, *args, **kwargs):
        """sb.call() that does not hold up the row loop."""
        return self._net(key, sb.call, key, fn, *args, **kwargs)

    def _blocked(self, key):
        # the breaker state is a locked file shared by all runners
        with self.state.released():
            return sb.blocked(key)

    def _lane(self, jobs):
        """One poll thread: run each [due, job] when due; job(now) -> next due time."""
        while not self._stop.is_set():
            for j in jobs:
                now = time.time()
                if now < j[0]:
                    continue
                try:
                    with self.state:
                        j[0] = j[1](now)
                except LaneStop:
                    return
                except Exception as e:
                    self.log("poll err:", j[1].__name__, repr(e)[:140])
                    j[0] = now + 5
                if self._stop.is_set():
                    return
            self._stop.wait(0.2)

    def _start_lanes(self):
        """Independent pollers, so one hanging source cannot delay the others.

        A job whose condition is not met looks again after a second.  SportyBet has
        no interval: _job_sporty_need only looks for a reason to ask it."""
        t = time.time()
        lanes = {
            "gismo-live": [[t + 3, self._job_delta], [t + 5, self._job_info]],
            "gismo-stats": [[t + 8, self._job_markets], [t + 11, self._job_detail],
                            [t + 11, self._job_situation], [t + 45, self._job_enrich]],
            "sportybet": [[t + 1, self._job_sporty_need]],
            "watch": [[t + 3, self._job_watch]],
            "flashscore": [[t + 5, self._job_fs_core], [t + 15, self._job_fs_stats]],
            "livescore": [[t + 10, self._job_ls_core], [t + 20, self._job_ls_stats]],
            "incidents": [[t + 5, self._job_incidents]],
            "context": [[t + 40, self._job_ext_context], [t + 120, self._job_lookup],
                        [t + 300, self._job_lineups]],
        }
        self._lanes = [threading.Thread(target=self._lane, args=(jobs,), name=name, daemon=True)
                       for name, jobs in lanes.items()]
        for th in self._lanes:
            th.start()

    def _stop_lanes(self):
        """Stop polling.  A thread still inside a request is left behind (daemon):
        _net() discards its answer, so it can no longer change the footer."""
        self._stop.set()
        end = time.time() + 2
        for th in self._lanes:
            th.join(max(0.0, end - time.time()))

    def _job_delta(self, now):
        d = self._g("match_timelinedelta")
        if isinstance(d, dict) and d.get("events"):
            self._merge_events(d.get("events") or [])
        return now + 4

    def _job_info(self, now):
        ni = self._g("match_info")
        if isinstance(ni, dict) and ni.get("match"):
            self.match_info = ni["match"]
            self._ok_at["gismo"] = time.time()
            if not self._gismo_ever:
                self._learn_coverage()
                for side in ("home", "away"):
                    self.team_uid[side] = ((self.match_info.get("teams") or {}).get(side) or {}).get("uid")
            self._back_n += 1
            if self.gismo_lost and self._back_n >= 2:
                self._gismo_back()
            self._apply_match_info()
        else:
            self._back_n = 0
        return now + 5

    def _job_detail(self, now):
        nd = self._g("match_detailsextended")
        if isinstance(nd, dict) and nd.get("values"):
            self.stats_src = nd
        return now + 11

    def _job_situation(self, now):
        ns = self._g("stats_match_situation")
        if isinstance(ns, dict) and ns.get("data"):
            self.sit_data = ns
        return now + 11

    def _job_markets(self, now):
        mm = self._g("match_markets")
        if mm:
            self._refresh_win_prob(mm)
        return now + 8

    def _job_enrich(self, now):
        fm2 = self._g("stats_match_form")
        if fm2:
            self._apply_form(fm2)
            self._refresh_recent_form(self.token)
        return now + 45

    def _job_fs_core(self, now):
        if not self.fs_id:
            return now + 1
        if self.fs_driven:
            self._poll_fs_core()
            return now + 5
        if now < self._next_confirm:
            return now + 1
        self._next_confirm = now + 30
        # keep FlashScore's score as a confirming source for gismo
        try:
            c = self._call(sb.FLASHSCORE, flashscore_api.core, self.fs_id, timeout=8, tries=1)
            if c:
                self.fs_core = c
                self._ok_at["flashscore"] = time.time()
        except sb.CoolingDown:
            pass
        except Exception as e:
            self.log("flashscore confirm core err:", repr(e)[:120])
        return now + 1

    def _job_fs_stats(self, now):
        if not self.fs_id:
            return now + 1
        try:
            self._poll_fs_stats()
        except Exception as e:
            self.log("external poll err:", repr(e)[:140])
        return now + (15 if self.fs_driven else 30)

    def _job_ls_core(self, now):
        if self.ls_id and self.fs_driven:
            self._poll_ls_core()
            return now + 10
        return now + 1

    def _job_ls_stats(self, now):
        if self.ls_id and self.fs_driven and not self.fs_stats:
            try:
                self._poll_ls_stats()
            except Exception as e:
                self.log("external poll err:", repr(e)[:140])
            return now + 60
        return now + 1

    def _job_incidents(self, now):
        if self.live_src and self.fs_driven:
            try:
                self._poll_ext_incidents(now)
            except Exception as e:
                self.log("external poll err:", repr(e)[:140])
            return now + 8
        return now + 1

    def _job_lookup(self, now):
        if (now >= self._next_lookup and (not self.fs_id or not self.ls_id)
                and (now - self.t_start < 1800 or self.gismo_lost)):
            self._next_lookup = now + 120
            self._lookup_external()
            self._write_meta()
        return now + 1

    def _job_lineups(self, now):
        if (self.ls_id or self.fs_id) and not self.lineups and not self.ext_lineups:
            self._poll_lineups()
            return now + 300
        return now + 1

    def _job_ext_context(self, now):
        if self.fs_id or self.ls_id:
            self._poll_ext_context()
            return now + 90
        return now + 1

    # ------------------------------------------------------------ main loop
    def run(self, max_seconds=None, stop_when_finished=True):
        self.t_start = time.time()
        self.net.start()
        self._new_paths()
        from Database.Get_data.live_db import LiveDB
        self.db = DbWriter(lambda: LiveDB("browser_free", self.mid), self.log)
        self.log("db:", self.db.path)

        self.event = self._initial_event()
        self.event_fetch_time = time.time()
        self.teams_for_keys = {"home": self.event.get("homeTeamName") or "",
                               "away": self.event.get("awayTeamName") or ""}
        self.base = {"Sport": "football", "Match ID": self.mid, "Start Time": "",
                     "Team A": "", "Team B": "", "Team A ID": "", "Team B ID": "",
                     "match_finished": False}
        self.score = (0, 0)
        try:
            hs, as_ = str(self.event.get("setScore") or "0:0").split(":")
            self.score = (int(hs), int(as_))
        except Exception:
            pass
        self._init_clock()
        self._seed_markets_from_event(self.event)
        while True:
            try:
                self.token = api_data.get_gismo_token()
                break
            except Exception as e:
                self.log("gismo token err, retry in 5s:", repr(e)[:120])
                time.sleep(5)
        self._initial_gismo()
        self._learn_coverage()
        if self._gismo_ever:
            self._ok_at["gismo"] = time.time()
            if self.fs_driven:
                self.score_source = "factscenter"
        else:           # no answer: the level is unknown, so treat it as a gismo match without gismo
            self.gismo_lost = self._fell_back = self.fs_driven = True
            self.log("gismo gave no coverage at start -> FlashScore / LiveScore drive until it answers")
        self._lookup_external()
        self._next_lookup = time.time() + 120
        self._apply_match_info()
        # Re-check the startup setScore now that the timeline is loaded: a
        # speculative gismo result (Possible goal) must not stick.  fs_driven
        # matches keep the external setScore; FlashScore/LiveScore confirm next.
        start_score = getattr(self, "score", (0, 0))
        if not self.fs_driven and start_score != (0, 0):
            self.score = (0, 0)
            self._consider_score(start_score, "startup")
        # Seed the external sources in a background thread so the ~1s row loop
        # starts immediately (the pre-loop polls were the 12-71s startup gap).
        # The lanes re-poll these at +5..+300s anyway, so this is best-effort.
        def _seed_external():
            with self.state:
                try:
                    if self.fs_driven:
                        if self.fs_id:
                            self._poll_fs_core()
                        if self.ls_id:
                            self._poll_ls_core()
                        self._poll_ext_incidents(time.time())
                    if self.fs_id:
                        self._poll_fs_stats()
                    if (self.ls_id or self.fs_id) and not self.lineups:
                        self._poll_lineups()
                    self._poll_ext_context()
                except Exception as e:
                    self.log("initial external poll err:", repr(e)[:140])
        threading.Thread(target=_seed_external, name="seed-external", daemon=True).start()
        self._write_meta()
        self._update_derived()
        if self.also_snapshot:
            try:
                import json as _j
                (self.out_dir / f"api_live_snapshot_{self.mid}.json").write_text(
                    _j.dumps(self._to_snapshot_dict(), ensure_ascii=False, default=str), encoding="utf-8")
            except Exception:
                pass
        self.log("teams:", self.base.get("Team A"), "v", self.base.get("Team B"),
                 "| clock:", self.event.get("playedSeconds"), "| status:", self.status_name)

        if stop_when_finished and self._startup_already_done():
            self.log("skip: match already finished or nearly finished at startup |",
                     self.status_name, "| clock:", self.event.get("playedSeconds"))
            self.net.stop()
            try:
                self.db.close()
            except Exception as e:
                self.log("db close err", repr(e)[:160])
            return self

        if self.socket_enabled:
            self.odds_thread = _OddsThread(self.event, self.markets, self.lock,
                                           logger=self.log,
                                           live_fn=lambda: self.is_live)
            self.odds_thread.start()
            time.sleep(0.2)

        t0 = self.t_start
        # stale-odds watchdog (same idea as the browser scraper): odds unchanged
        # too long while live -> resubscribe the socket
        api_odds_last = None
        api_odds_last_change = time.time()
        api_last_odds_recover = 0.0
        # Rows are due at t_start + k*tick + 0.2: a fixed schedule, so the time a
        # row takes does not add up to a skipped second, and int(now - t_start)
        # gives every row its own Timestamp.
        next_row = t0 + 0.2 + self.tick * (int((time.time() - t0) / self.tick) + 1)
        end_row_written = False
        self._start_ws_lanes()
        self._start_lanes()
        try:
            while True:
                delay = next_row - time.time()
                if delay > 2 * self.tick:           # the PC clock was set back
                    delay = self.tick
                    next_row = time.time() + delay
                if delay > 0:
                    time.sleep(delay)
                loop_start = time.time()
                now = loop_start
                missed = max(0, int((now - next_row) / self.tick))
                next_row += (missed + 1) * self.tick
                if max_seconds is not None and now - t0 >= max_seconds:
                    break
                # the poll threads can finish the match between two rows: still
                # write the closing row (match_finished) before stopping
                if stop_when_finished and self.finished and end_row_written:
                    break
                # postponed/abandoned match that never kicked off: don't loop forever
                if (not self._saw_live and self._saw_live_at is None
                        and (now - t0) > 3 * 3600):
                    self.log("never went live for 3h - stopping (postponed/abandoned)")
                    self.finished = True
                    break
                work = time.perf_counter()
                with self.state:
                    self._apply_source_policy(now)
                    self._update_derived()
                    row = self._build_row(now)
                    self._write_row(row)
                    self.net.note(row)
                    self._row_span = (self._row_span[0] if self._row_span else now, now)
                    self._write_new_events(now)
                    end_row_written = self.finished
                self.timing.row(time.perf_counter() - work, missed)
                self.timing.report(self.db, extra=self._http_text())

                # ---- stale-odds watchdog -----------------------------------
                # If the odds feed stops changing for STALE_ODDS_SECS while the
                # match is live (e.g. a socket that silently stopped pushing,
                # like the browser's all-locked page), resubscribe the socket.
                try:
                    if self._odds_now != api_odds_last:
                        api_odds_last = self._odds_now
                        api_odds_last_change = loop_start
                    elif (self.odds_thread is not None and self.is_live
                          and not self.finished
                          and "halftime" not in self.status_name.lower()
                          and (loop_start - api_odds_last_change) >= 20.0
                          and (loop_start - api_last_odds_recover) >= 60.0):
                        api_last_odds_recover = loop_start
                        self.log(f"[RECOVER-ODDS] API odds unchanged for "
                                 f"{loop_start - api_odds_last_change:.0f}s while live "
                                 f"- resubscribing socket")
                        self.odds_thread.request_resubscribe()
                        api_odds_last_change = loop_start
                except Exception:
                    pass

                if self.rows_written % 20 == 0:
                    self.log(f"t={row['Timestamp']} clock={row['match_minute']}:{row['match_second']} "
                             f"({self.period}) score={row.get('match_score_home')}:{row.get('match_score_away')} "
                             f"odds={sum(1 for k in row if k not in self._non_odds())} "
                             f"events={self.events_written} markets={len(self.markets)}")
        except KeyboardInterrupt:
            self.log("KeyboardInterrupt")
        finally:
            self._stop_lanes()
            self._stop_ws_lanes()
            self.net.stop()
            self.timing.report(self.db, final=True, extra=self._http_text())
            if self.odds_thread is not None:
                self.odds_thread.stop()
            self.final_footer()
            try:
                self.db.close()     # writes what is queued / buffered and closes the DB
            except Exception as e:
                self.log("db close err", repr(e)[:160])
            self.log("done. rows:", self.rows_written, "events:", self.events_written,
                     "odds markets:", len(self.markets), "finished:", self.finished)
        return self

    # ------------------------------------------------------------ footer
    def _non_odds(self):
        return {"Match ID", "Sport", "Start Time", "Team A", "Team A ID", "Team B",
                "Team B ID", "Timestamp", "match_finished", "net_latency_ms", "net_ok",
                "net_status", "src_latency_ms"}

    def _to_snapshot_dict(self):
        return {"match_id": self.mid, "event": self.event, "match_info": self.match_info,
                "stats": self.stats, "situation": self.situation, "latest_event": self.latest_ev,
                "ball_csv": self.ball_csv, "win_prob": self.win_prob, "form_pct": self.form_pct,
                "recent_form": self.recent_form, "h2h_matches": self.h2h_matches,
                "h2h_text": self.h2h_text, "lineups": self.lineups,
                "timeline": api_data.parse_timeline(self.timeline_sorted),
                "markets": list(self.markets.values())}

    def _apply_factscenter(self, fc):
        """Fallback: use SportyBet's own setScore/status when Sportradar's gismo
        feed has no live data for this match (some low-tier leagues are not
        carried by gismo but SportyBet still settles them, e.g. 6:1 finals)."""
        ss = fc.get("setScore")
        if ss:
            try:
                h, a = (int(x) for x in str(ss).split(":"))
                self._fc_score = (h, a)
            except Exception:
                pass
        ext_driving = self.fs_driven and self.live_src in ("flashscore", "livescore")
        if ss and not ext_driving:
            try:
                h, a = (int(x) for x in str(ss).split(":"))
                # With no gismo live score, SportyBet's score is the only one:
                # follow every change (the old 0:0-only rule froze it after the
                # first goal).  A lone SportyBet report still needs a Goal event
                # or gismo/FlashScore confirmation when gismo is covering.
                if self.fs_driven:
                    self._ext_score((h, a))
                    self.score_source = betgenius.source_label(fc)
                elif not self._gismo_live:
                    self._consider_score((h, a), "factscenter")
            except Exception:
                pass
        if self.fs_driven and not ext_driving and betgenius.can_drive_score_clock(fc):
            self._apply_sporty_live_state(fc)
        st = str(fc.get("status") or "")
        if st in ("1", "4"):
            self.is_live = True
            if not self._saw_live:
                self._saw_live = True
                self._saw_live_at = time.time()
            if self._kickoff_wall is None and self.clock_anchor_sec in (None, 0):
                self._ensure_kickoff_clock()
        ms = str(fc.get("matchStatus") or "").lower()
        if ms in ("ended", "finished", "ft", "aet", "pen",
                  "postponed", "cancelled", "abandoned"):
            self.finished = True
            self.period = "2nd"

    # ------------------------------------------------------------ external sources
    def _lookup_external(self):
        """Find this match on FlashScore (and LiveScore when gismo has no lineup)."""
        home = self.teams_for_keys.get("home") or self.base.get("Team A") or ""
        away = self.teams_for_keys.get("away") or self.base.get("Team B") or ""
        start = self.event.get("estimateStartTime")
        if not self.fs_id and self._blocked(sb.FLASHSCORE):
            self.log("flashscore lookup skipped (cooling down, will retry)")
        if not self.fs_id and not self._blocked(sb.FLASHSCORE):
            try:
                ev = self._net("flashscore_lookup", self._find_flashscore, home, away, start)
                if ev:
                    self.fs_id = ev["id"]
                    self.log(f"flashscore match {self.fs_id}: {ev['home']} v {ev['away']} "
                             f"({ev['league']}, name score {ev.get('match_score')}) "
                             f"role={'live source' if self.fs_driven else 'extra stats'}")
                    try:
                        self._poll_fs_stats()
                    except Exception as e:
                        self.log("flashscore stats after lookup err:", repr(e)[:120])
                else:
                    self.log("flashscore: match not found (will retry)")
            except Exception as e:
                self.log("flashscore lookup err:", repr(e)[:140])
        need_ls = (self.fs_driven or not self.lineups or self._form_h2h_missing()
                   or not self.ext_detail.get("referee") or not self.ext_detail.get("venue"))
        if not self.ls_id and need_ls:
            try:
                ev = self._net("livescore_lookup", sb.call, sb.LIVESCORE,
                                  self._find_livescore, home, away, start)
                if ev:
                    self.ls_id = ev["id"]
                    self.log(f"livescore match {self.ls_id}: {ev['home']} v {ev['away']} "
                             f"({'backup live source' if self.fs_driven else 'lineup/form fallback'})")
            except sb.CoolingDown:
                pass
            except Exception as e:
                self.log("livescore lookup err:", repr(e)[:140])
        if not self.goal_id:
            home = self.teams_for_keys.get("home") or self.base.get("Team A") or ""
            away = self.teams_for_keys.get("away") or self.base.get("Team B") or ""
            try:
                gm = goal_api.find_match(home, away)
                if gm and gm.get("id"):
                    self.goal_id = gm["id"]
                    self.log(f"goal match id {self.goal_id}: "
                             f"{((gm.get('teamA') or {}).get('name'))} v "
                             f"{((gm.get('teamB') or {}).get('name'))}")
            except Exception as e:
                self.log("goal lookup err:", repr(e)[:120])

    def _ok_key(self, source):
        if source == reg.FLASHSCORE_PUSH:
            return "flashscore_push"
        if source == reg.SPORTRADAR_WS:
            return "sportradar_ws"
        return source

    def _live_src_name(self, source):
        if source == reg.FLASHSCORE_PUSH:
            return "flashscore"
        if source == reg.MSPORT:
            return "msport"
        if source == reg.MOZZART:
            return "mozzart"
        if source == reg.BETWAY:
            return "betway"
        if source == reg.WINLINE:
            return "winline"
        if source == reg.GOAL:
            return "goal"
        if source == reg.SPORTRADAR_WS:
            return "sportradar_ws"
        return source

    def _core_for(self, source):
        alias = {
            "flashscore": reg.FLASHSCORE, "livescore": reg.LIVESCORE,
            "msport": reg.MSPORT, "mozzart": reg.MOZZART, "betway": reg.BETWAY,
            "winline": reg.WINLINE, "goal": reg.GOAL,
            "sportradar_ws": reg.SPORTRADAR_WS, "flashscore_push": reg.FLASHSCORE_PUSH,
        }
        source = alias.get(source, source)
        if source == reg.FLASHSCORE_PUSH:
            return self.fs_push_core or self.fs_core
        if source == reg.FLASHSCORE:
            return self.fs_core or self.fs_push_core
        if source == reg.LIVESCORE:
            return self.ls_core
        if source == reg.MSPORT:
            return self.ms_core
        if source == reg.MOZZART:
            return self.mz_core
        if source == reg.BETWAY:
            return self.bw_core
        if source == reg.WINLINE:
            return self.wl_core
        if source == reg.GOAL:
            return self.goal_core
        if source == reg.SPORTRADAR_WS:
            return self.sr_ws_core
        return {}

    def _patch_to_core(self, patch: dict) -> dict:
        core = {}
        if patch.get("score_home") is not None and patch.get("score_away") is not None:
            core["score_home"] = patch["score_home"]
            core["score_away"] = patch["score_away"]
        if patch.get("stage"):
            core["stage"] = patch["stage"]
        sec = patch.get("clock_sec")
        if sec is None:
            raw = patch.get("clock_raw")
            if raw not in (None, ""):
                if isinstance(raw, (int, float)):
                    sec = int(raw)
                else:
                    sec = _parse_played_seconds(str(raw).replace("'", ":"))
        if sec is not None:
            now = patch.get("at") or time.time()
            stg = (core.get("stage") or "").lower()
            if "2nd" in stg:
                core["stage"] = core.get("stage") or "2nd half"
                core["stage_start"] = int(now - max(0, sec - 45 * 60))
            elif "1st" in stg or not stg:
                core["stage"] = core.get("stage") or "1st half"
                core["stage_start"] = int(now - sec)
            core["clock_at"] = (now, sec)
        if patch.get("finished"):
            core["finished"] = True
        return core

    def _on_ms_patch(self, patch):
        with self.state:
            self.ms_core = self._patch_to_core(patch)
            self._ok_at["msport"] = patch.get("at", time.time())
            self._note_source("msport")
            self._pick_live_source()
            if self.fs_driven and self.live_src == "msport":
                self._apply_ext_core(self.ms_core, "msport")

    def _on_mz_patch(self, patch):
        with self.state:
            self.mz_core = self._patch_to_core(patch)
            self._ok_at["mozzart"] = patch.get("at", time.time())
            self._note_source("mozzart")
            self._pick_live_source()
            if self.fs_driven and self.live_src == "mozzart":
                self._apply_ext_core(self.mz_core, "mozzart")

    def _on_bw_patch(self, patch):
        with self.state:
            self.bw_core = self._patch_to_core(patch)
            self._ok_at["betway"] = patch.get("at", time.time())
            self._note_source("betway")
            self._pick_live_source()
            if self.fs_driven and self.live_src == "betway":
                self._apply_ext_core(self.bw_core, "betway")

    def _on_wl_patch(self, patch):
        with self.state:
            self.wl_core = self._patch_to_core(patch)
            self._ok_at["winline"] = patch.get("at", time.time())
            self._note_source("winline")
            self._pick_live_source()
            if self.fs_driven and self.live_src == "winline":
                self._apply_ext_core(self.wl_core, "winline")

    def _on_goal_patch(self, patch):
        with self.state:
            self.goal_core = self._patch_to_core(patch)
            self._ok_at["goal"] = patch.get("at", time.time())
            self._note_source("goal")
            if patch.get("goal_event") and self.goal_id:
                threading.Thread(target=self._goal_rest_refresh, daemon=True).start()
            self._pick_live_source()
            if self.fs_driven and self.live_src == "goal":
                self._apply_ext_core(self.goal_core, "goal")

    def _goal_rest_refresh(self):
        try:
            blob = goal_api.match_refresh(self.goal_id)
            patch = goal_api.patch_from_refresh(blob)
            if not patch:
                return
            patch["at"] = time.time()
            with self.state:
                merged = {**self.goal_core, **self._patch_to_core(patch)}
                self.goal_core = merged
                self._ok_at["goal"] = patch["at"]
                if self.fs_driven and self.live_src == "goal":
                    self._apply_ext_core(self.goal_core, "goal")
            sb.success(sb.GOAL)
        except Exception as e:
            sb.failure(sb.GOAL, e)
            self.log("goal refresh err:", repr(e)[:120])

    def _on_sr_ws_patch(self, patch):
        with self.state:
            self.sr_ws_core = self._patch_to_core(patch)
            self._ok_at["sportradar_ws"] = patch.get("at", time.time())
            self._note_source("sportradar_ws")
            self._pick_live_source()
            if not self.fs_driven and self._score_driver == "sportradar_ws":
                sc = self.sr_ws_core
                if sc.get("score_home") is not None:
                    self._consider_score((sc["score_home"], sc["score_away"]), "sportradar_ws")
                self._apply_ext_core(sc, "sportradar_ws")

    def _on_fs_push(self, core):
        with self.state:
            self.fs_push_core = core
            if core.get("score_home") is not None:
                self.fs_core = {**self.fs_core, **core}
            self._ok_at["flashscore_push"] = core.get("at", time.time())
            self._note_source("flashscore_push")
            self._pick_live_source()
            if self.fs_driven and self.live_src == "flashscore":
                self._apply_ext_core(self.fs_push_core or self.fs_core, "flashscore")

    def _apply_source_policy(self, now):
        """Merge score/clock from the highest-priority fresh source in the chain."""
        self._pick_live_source()
        if self.fs_driven and self.live_src in (
                "flashscore", "livescore", "msport", "mozzart",
                "betway", "winline", "goal"):
            c = self._core_for(self.live_src)
            if c:
                self._apply_ext_core(c, self.live_src)
        elif not self.fs_driven and self._score_driver == "sportradar_ws" and self.sr_ws_core:
            sc = self.sr_ws_core
            if sc.get("score_home") is not None:
                self._consider_score((sc["score_home"], sc["score_away"]), "sportradar_ws")
            self._apply_ext_core(sc, "sportradar_ws")
        elif self.fs_driven and self.live_src in ("betgenius", "sportybet"):
            pass  # sporty fallback path unchanged

    def _start_ws_lanes(self):
        self._ws_threads = []
        if self._stop.is_set():
            return
        if not chaos.lane_disabled(reg.MSPORT):
            try:
                ev = sb.call(sb.MSPORT, msport_api.find_sr_match, self.mid)
                topic = msport_api.status_topic(ev) if ev else None
                if topic:
                    t = msport_socket.MSportSocket(topic, self._on_ms_patch, logger=self.log,
                                                    stop_event=self._stop)
                    t.start()
                    self._ws_threads.append(t)
                    self.log("msport ws topic:", topic)
            except sb.CoolingDown:
                pass
            except Exception as e:
                self.log("msport topic err:", repr(e)[:120])
        if not chaos.lane_disabled(reg.MOZZART):
            t = mozzart_socket.MozzartSocket(self.mid, self._on_mz_patch, logger=self.log,
                                             stop_event=self._stop)
            t.start()
            self._ws_threads.append(t)
        if (self.gismo_base and not self.gismo_lost
                and not chaos.lane_disabled(reg.SPORTRADAR_WS)):
            t2 = sportradar_ws.SportradarWsLane(self.mid, lambda: self.token, self._on_sr_ws_patch,
                                                logger=self.log, stop_event=self._stop)
            t2.start()
            self._ws_threads.append(t2)
        if self.fs_id and not chaos.lane_disabled(reg.FLASHSCORE_PUSH):
            t3 = flashscore_push.FlashScorePushLane(self.fs_id, self._on_fs_push, logger=self.log,
                                                      stop_event=self._stop)
            t3.start()
            self._ws_threads.append(t3)
        if not chaos.lane_disabled(reg.BETWAY):
            t4 = betway_socket.BetwaySocket(self.mid, self._on_bw_patch, logger=self.log,
                                            stop_event=self._stop)
            t4.start()
            self._ws_threads.append(t4)
        if not chaos.lane_disabled(reg.WINLINE):
            t5 = winline_socket.WinlineSocket(self.mid, self._on_wl_patch, logger=self.log,
                                              stop_event=self._stop)
            t5.start()
            self._ws_threads.append(t5)
        gid = self.goal_id
        if not gid:
            home = self.teams_for_keys.get("home") or self.base.get("Team A") or ""
            away = self.teams_for_keys.get("away") or self.base.get("Team B") or ""
            try:
                gm = goal_api.find_match(home, away)
                if gm and gm.get("id"):
                    self.goal_id = gid = gm["id"]
            except Exception:
                pass
        if gid and not chaos.lane_disabled(reg.GOAL):
            t6 = goal_socket.GoalSocket(gid, self._on_goal_patch, logger=self.log,
                                        stop_event=self._stop)
            t6.start()
            self._ws_threads.append(t6)
            self.log("goal ws id:", gid)

    def _stop_ws_lanes(self):
        for t in self._ws_threads:
            try:
                t.stop()
            except Exception:
                pass
        end = time.time() + 1.5
        for t in self._ws_threads:
            t.join(max(0.0, end - time.time()))

    def _pick_live_source(self):
        """Pick the driving external live source using source_registry order."""
        now = time.time()
        chain = reg.score_clock_chain(
            gismo_base_level=self.gismo_base and not self.gismo_lost,
            gismo_lost=self.gismo_lost,
        )
        src = None
        for s in chain:
            if s in (reg.GISMO, reg.BETGENIUS):
                continue
            key = self._ok_key(s)
            core = self._core_for(s)
            if not core or not self._fresh(key, now):
                continue
            bk = reg.breaker_key(s)
            if bk and self._blocked(bk):
                continue
            if s == reg.FLASHSCORE and self.fs_fails >= 3:
                continue
            if s == reg.LIVESCORE and self.ls_fails >= 3:
                continue
            src = self._live_src_name(s)
            break
        if not src and self.fs_driven:
            fallback = self._sporty_label or (
                betgenius.source_label(self._sporty_ev) if self._sporty_ev else None)
            src = fallback or self.live_src
        if not self.fs_driven:
            self._score_driver = src or (reg.GISMO if self.gismo_base and not self.gismo_lost else None)
            return
        if not src:
            return
        fs_ok = src == "flashscore"
        ls_ok = src == "livescore"
        if fs_ok and self.ls_id and self.ls_core and self._fresh("livescore", now):
            if _ext_progress(self.ls_core) > _ext_progress(self.fs_core or self.fs_push_core or {}):
                self._fs_behind_since = self._fs_behind_since or now
                if now - self._fs_behind_since < 90:
                    fs_ok = False
                    src = "livescore"
                    ls_ok = True
            else:
                self._fs_behind_since = None
        if src == self.live_src:
            return
        self.log(f"live source: {self.live_src} -> {src}")
        if self.live_src or self.gismo_base:
            self._switched_at = now
        self.live_src = src
        self.score_source = src
        self._note_source(src)
        if src in ("flashscore", "livescore", "msport", "mozzart", "sportradar_ws",
                   "betway", "winline", "goal"):
            self._apply_ext_core(self._core_for(src), src)
        elif src in ("betgenius", "sportybet") and self._sporty_ev and now - self._sporty_at < 90:
            self._apply_sporty_live_state(self._sporty_ev)
        if getattr(self, "db", None) is not None:
            self._write_meta()

    def _poll_fs_core(self):
        """FlashScore score / stage / clock anchor for an fs_driven match."""
        try:
            c = self._call(sb.FLASHSCORE, flashscore_api.core, self.fs_id, timeout=8, tries=1)
        except sb.CoolingDown:
            self.fs_core = {}       # stale by the time the cooldown ends
            self._pick_live_source()
            return
        except Exception as e:
            self.fs_fails += 1
            if self.fs_fails == 1:
                self.log("flashscore core err:", repr(e)[:120])
            self._pick_live_source()
            return
        if self.fs_fails >= 3:
            self.log("flashscore core ok again")
        self.fs_fails = 0
        if c:
            self.fs_core = c
            self._ok_at["flashscore"] = time.time()
        self._pick_live_source()
        if c and self.live_src == "flashscore":
            self._apply_ext_core(c, "flashscore")

    def _poll_ls_core(self):
        """LiveScore live state (backup live source for an fs_driven match)."""
        try:
            c = self._call(sb.LIVESCORE, livescore_api.core, self.ls_id, timeout=8)
        except sb.CoolingDown:
            self.ls_core = {}
            self._pick_live_source()
            return
        except Exception as e:
            self.ls_fails += 1
            if self.ls_fails == 1:
                self.log("livescore core err:", repr(e)[:120])
            self._pick_live_source()
            return
        self.ls_fails = 0
        if c:
            self.ls_core = c
            self._ok_at["livescore"] = time.time()
        self._pick_live_source()
        if c and self.live_src == "livescore":
            self._apply_ext_core(c, "livescore")

    def _apply_ext_core(self, c, src):
        """Score / stage / period / clock from the active external live source."""
        if not c:
            return
        if c.get("score_home") is not None and c.get("score_away") is not None:
            self._ext_score((c["score_home"], c["score_away"]))
        stage = c.get("stage") or ""
        if stage and stage.lower() == self._stuck_status:
            stage = ""      # SportyBet showed that the match has moved on
        elif stage:
            self._stuck_status = None
        if c.get("status") in (2, 3) or stage in ("1st half", "halftime", "2nd half"):
            self.is_live = True
            if not self._saw_live:
                self._saw_live = True
                self._saw_live_at = time.time()
        if self._seen_second_half and stage in ("1st half", "halftime"):
            stage = ""      # a lagging source must not take the match back
        if stage:
            self.status_name = stage
        start = c.get("stage_start")
        if stage == "1st half":
            self.period = "1st"
            self._was_halftime = False
            if start:
                self.clock_anchor_sec, self.clock_anchor_wall = 0, float(start)
        elif stage == "halftime":
            self.period = "1st"
            self._was_halftime = True
        elif stage == "2nd half":
            self.period = "2nd"
            self._was_halftime = False
            self._seen_second_half = True
            if start:
                self.clock_anchor_sec, self.clock_anchor_wall = 45 * 60, float(start)
        if stage in ("1st half", "2nd half") and c.get("clock_at"):
            # LiveScore Etm: (epoch, match seconds) - exact while the clock runs
            self.clock_anchor_wall, self.clock_anchor_sec = c["clock_at"]
        elif stage in ("1st half", "2nd half") and not start:
            est = (livescore_api if src == "livescore" else flashscore_api).clock_seconds(c)
            now = time.time()
            cur = (None if self.clock_anchor_wall is None
                   else self.clock_anchor_sec + (now - self.clock_anchor_wall))
            if est is not None and (cur is None or abs(cur - est) > 75):
                self.clock_anchor_sec, self.clock_anchor_wall = est, now
        if c.get("finished"):
            self.finished = True
            self.period = "2nd"
        self._keep_ht_and_venue(c)

    def _keep_ht_and_venue(self, c):
        """HT score / venue from an external core, only when still missing."""
        stage = (c or {}).get("stage") or ""
        ht_ok = (c.get("finished") or stage in (
            "halftime", "2nd half", "ended", "extra time", "penalties",
            "after extra time", "after penalties"))
        if ht_ok and c.get("ht_score_home") is not None and self.ht_score_home is None:
            self.ht_score_home = c["ht_score_home"]
        if ht_ok and c.get("ht_score_away") is not None and self.ht_score_away is None:
            self.ht_score_away = c["ht_score_away"]
        if c.get("venue") and not self.ext_detail.get("venue"):
            self.ext_detail["venue"] = c["venue"]

    def _apply_sporty_live_state(self, ev, take_score=True):
        """Score / clock / period from SportyBet live-list or factsCenter fields."""
        st = betgenius.parse_state(ev)
        if not st:
            return
        self._sporty_ev = ev
        self._sporty_label = st["label"]
        at = self._sporty_at or time.time()         # a shared answer can be up to a minute old
        if take_score:
            self._ext_score((st["score_home"], st["score_away"]))
            self.score_source = st["label"]
        if str(st.get("status") or "") in ("1", "4") or st["stage"] in (
                "1st half", "halftime", "2nd half"):
            self.is_live = True
            if not self._saw_live:
                self._saw_live = True
                self._saw_live_at = time.time()
        stage = st["stage"]
        if self._seen_second_half and stage in ("1st half", "halftime"):
            stage = ""
        if stage:
            self.status_name = stage
        if not (self._seen_second_half and st["period"] == "1st"):
            self.period = st["period"]
        if stage == "halftime":
            self._was_halftime = True
            self.clock_anchor_sec, self.clock_anchor_wall = 45 * 60, time.time()
        elif stage == "2nd half":
            self._was_halftime = False
            self._seen_second_half = True
        elif stage == "1st half":
            self._was_halftime = False
        played = st.get("played_seconds")
        if played is not None and stage != "halftime":
            self.clock_anchor_sec, self.clock_anchor_wall = int(played), at
        if st.get("finished"):
            self.finished = True
            self.period = "2nd"

    def _poll_fs_stats(self):
        try:
            st = self._call(sb.FLASHSCORE, flashscore_api.stats, self.fs_id, timeout=8, tries=1)
        except sb.CoolingDown:
            return
        if st:
            self.fs_stats = st

    def _poll_ls_stats(self):
        try:
            st = self._call(sb.LIVESCORE, livescore_api.stats, self.ls_id, timeout=8)
        except sb.CoolingDown:
            return
        if st:
            self.ls_stats = st

    def _ext_event_dup(self, inc, src):
        """True when the other live source already wrote this event: goals
        match on the score after, other events on type + team + minute +-1."""
        typ, team, m, sa = (inc["event_type"], inc["event_team"], inc.get("minute"),
                            inc.get("score_after"))
        dup = False
        for s, t, tm, mm, ss in self.ext_event_keys:
            if s == src:
                continue
            if typ == "Goal" and t == "Goal" and sa and ss:
                dup = dup or sa == ss
            elif t == typ and tm == team and m is not None and mm is not None and abs(m - mm) <= 1:
                dup = True
        self.ext_event_keys.append((src, typ, team, m, sa))
        return dup

    def _poll_ext_incidents(self, now):
        """Incidents of the active live source -> events table (fs_driven only)."""
        src = self.live_src
        try:
            if src == "flashscore":
                incs = self._call(sb.FLASHSCORE, flashscore_api.incidents, self.fs_id, timeout=8, tries=1)
            elif src == "livescore":
                incs = self._call(sb.LIVESCORE, livescore_api.incidents, self.ls_id, timeout=8)
            else:
                return
        except sb.CoolingDown:
            return
        now = max(now, time.time())     # rows kept being written during the request
        for inc in incs:
            if inc["id"] in self.fs_seen_incidents:
                continue
            self.fs_seen_incidents.add(inc["id"])
            if inc["event_type"] == "Goal" and inc.get("score_after"):
                try:
                    self._goal_seen = (tuple(int(x) for x in str(inc["score_after"]).split(":")), now)
                except ValueError:
                    pass
            if self._ext_event_dup(inc, src):
                continue
            if self.gismo_base:
                if self.book.absorb("gismo", inc["event_type"], inc["event_team"],
                                    inc.get("minute"), inc.get("score_after")):
                    continue        # gismo wrote it before it was lost
                if inc.get("minute") is not None and inc["minute"] < self._lost_minute - 2:
                    continue        # from the time gismo covered
                self.book.add("external", inc["event_type"], inc["event_team"],
                              inc.get("minute"), inc.get("score_after"))
            row = {
                "event_minute": inc["event_minute"], "event_type": inc["event_type"],
                "event_team": inc["event_team"], "event_player": inc.get("player"),
                "event_source": src, "Timestamp": int(now - self.t_start),
            }
            if inc.get("assist"):
                row["event_assist"] = inc["assist"]
            if inc.get("player_out"):
                row["event_player_out"] = inc["player_out"]
            if inc.get("player_in"):
                row["event_player_in"] = inc["player_in"]
            if inc.get("injury"):
                row["event_injury"] = inc["injury"]
            self.db.insert_event(row)
            self.events_written += 1
        if incs:
            last = incs[-1]
            self.fs_latest_ev = {"latest_event_minute": last.get("minute"),
                                 "latest_event_type": last.get("event_type"),
                                 "latest_event_team": last.get("event_team")}

    def _poll_lineups(self):
        if self.lineups or self.ext_lineups:
            return
        if self.ls_id:
            try:
                lu = self._call(sb.LIVESCORE, livescore_api.lineups, self.ls_id, timeout=8)
            except sb.CoolingDown:
                lu = None
            except Exception as e:
                self.log("livescore lineups err:", repr(e)[:120])
                lu = None
            if lu:
                self.ext_lineups = lu
                self.ext_lineup_source = "livescore"
                self.log("livescore lineups loaded")
                return
        if self.fs_id and not self._blocked(sb.FLASHSCORE):
            try:
                lu = self._call(sb.FLASHSCORE, flashscore_api.lineups, self.fs_id, timeout=8, tries=1)
            except sb.CoolingDown:
                return
            except Exception as e:
                self.log("flashscore lineups err:", repr(e)[:120])
                return
            if lu:
                self.ext_lineups = lu
                self.ext_lineup_source = "flashscore"
                self.log("flashscore official lineups loaded")

    def _form_h2h_missing(self):
        fp = self.form_pct or {}
        rf = self.recent_form or {}
        return (not fp.get("home_form_pct") or not fp.get("away_form_pct")
                or not rf.get("home_recent_form") or not rf.get("away_recent_form")
                or not self.h2h_text)

    def _form_due(self, src, final=False):
        """Form/h2h does not change during a match: a source that answered without
        the missing value is not asked again every 90 s."""
        return self._form_h2h_missing() and (
            final or time.time() - self._form_asked.get(src, 0) >= FORM_RETRY)

    def _apply_form_fallback(self, blob):
        """Fill gismo footer form/h2h keys only when the existing value is missing."""
        if not blob:
            return False
        filled = False
        self.form_pct = self.form_pct or {}
        self.recent_form = self.recent_form or {}
        for k in ("home_form_pct", "away_form_pct"):
            if not self.form_pct.get(k) and blob.get(k):
                self.form_pct[k] = blob[k]
                filled = True
        for k in ("home_recent_form", "away_recent_form"):
            if not self.recent_form.get(k) and blob.get(k):
                self.recent_form[k] = blob[k]
                filled = True
        if not self.h2h_text and blob.get("h2h_previous_meetings"):
            self.h2h_text = blob["h2h_previous_meetings"]
            if blob.get("h2h_matches") and not self.h2h_matches:
                self.h2h_matches = blob["h2h_matches"]
            filled = True
        if filled and blob.get("form_source") and not self.form_source:
            self.form_source = blob["form_source"]
        return filled

    def _merge_detail(self, d):
        for k, v in (d or {}).items():
            if v in (None, "") or self.ext_detail.get(k) not in (None, ""):
                continue
            if k in ("ht_score_home", "ht_score_away"):
                continue
            self.ext_detail[k] = v
        if d:
            self._keep_ht_and_venue({
                "ht_score_home": d.get("ht_score_home"),
                "ht_score_away": d.get("ht_score_away"),
                "venue": d.get("venue"),
                "finished": True,     # match_detail HT is only set after HT
                "stage": "ended",
            })

    def _poll_ext_context(self, final=False):
        """Referee/venue, missing players, form/h2h fallback.  Never overwrites gismo."""
        if self.fs_id and not self._blocked(sb.FLASHSCORE):
            try:
                self._merge_detail(self._call(sb.FLASHSCORE, flashscore_api.match_detail,
                                           self.fs_id, timeout=8, tries=1))
            except sb.CoolingDown:
                pass
            except Exception as e:
                self.log("flashscore detail err:", repr(e)[:120])
            if not (self.ext_detail.get("home_missing_players")
                    or self.ext_detail.get("away_missing_players")):
                try:
                    miss = self._call(sb.FLASHSCORE, flashscore_api.missing_players,
                                   self.fs_id, timeout=8, tries=1)
                    self._merge_detail(miss)
                except sb.CoolingDown:
                    pass
                except Exception as e:
                    self.log("flashscore missing players err:", repr(e)[:120])
            if self._form_due("flashscore", final):
                try:
                    home = self.base.get("Team A") or self.teams_for_keys.get("home") or ""
                    away = self.base.get("Team B") or self.teams_for_keys.get("away") or ""
                    blob = self._call(sb.FLASHSCORE, flashscore_api.h2h_form, self.fs_id,
                                   home, away, timeout=8, tries=1)
                    self._form_asked["flashscore"] = time.time()
                    if self._apply_form_fallback(blob):
                        self.log("flashscore form/h2h fallback loaded")
                except sb.CoolingDown:
                    pass
                except Exception as e:
                    self.log("flashscore form/h2h err:", repr(e)[:120])
        if self.ls_id:
            if not self.ext_detail.get("referee") or not self.ext_detail.get("venue"):
                try:
                    self._merge_detail(self._call(sb.LIVESCORE, livescore_api.info,
                                               self.ls_id, timeout=8))
                except sb.CoolingDown:
                    pass
                except Exception as e:
                    self.log("livescore info err:", repr(e)[:120])
            if self.ht_score_home is None or not self.ext_detail.get("venue"):
                try:
                    c = self._call(sb.LIVESCORE, livescore_api.core, self.ls_id, timeout=8)
                    if c:
                        self._keep_ht_and_venue(c)
                except sb.CoolingDown:
                    pass
                except Exception as e:
                    self.log("livescore ht/venue err:", repr(e)[:120])
            if self._form_due("livescore", final):
                try:
                    blob = self._call(sb.LIVESCORE, livescore_api.h2h_form, self.ls_id, timeout=8)
                    self._form_asked["livescore"] = time.time()
                    if self._apply_form_fallback(blob):
                        self.log("livescore form/h2h fallback loaded")
                except sb.CoolingDown:
                    pass
                except Exception as e:
                    self.log("livescore form/h2h err:", repr(e)[:120])

    def _note_source(self, src):
        if src and src not in self.live_srcs_used:
            self.live_srcs_used.append(src)

    def _live_sources_used(self):
        """Comma-separated sources that actually contributed, never 'N/A'."""
        used = []
        if self.gismo_base and self._gismo_ever:
            used.append("gismo")
        for src in self.live_srcs_used:
            if src and src not in used:
                used.append(src)
        if self.fs_id and "flashscore" not in used:
            used.append("flashscore")
        if self.ls_id and "livescore" not in used:
            used.append("livescore")
        for extra in ("msport", "mozzart", "betway", "winline", "goal",
                      "sportradar_ws", "flashscore_push"):
            if self._ok_at.get(extra) and extra not in used:
                used.append(extra)
        if self.fs_driven and not used:
            used.append(self.live_src or "flashscore")
        return ",".join(used) or "gismo"

    def _write_meta(self):
        """One-row per-match constants (league, teams, ids) - joined by match_id."""
        cat = (self.event.get("sport") or {}).get("category") or {}
        meta = {
            "match_id": self.mid,
            "sport": "football",
            "start_time": self.event.get("estimateStartTime") or "",
            "team_a": self.base.get("Team A", ""),
            "team_b": self.base.get("Team B", ""),
            "team_a_id": self.base.get("Team A ID", ""),
            "team_b_id": self.base.get("Team B ID", ""),
            "country": cat.get("name") or "",
            "league": (cat.get("tournament") or {}).get("name") or "",
            "coverage_level": self.coverage.get("lmtsupport"),
            "live_source": (self.live_src if (self.fs_driven and self.live_src)
                            else (self._score_driver or "gismo")),
            "live_sources_used": self._live_sources_used(),
            "score_source": (self.score_source if self.fs_driven
                             else (self._score_driver or "gismo")),
            "flashscore_id": self.fs_id or "",
            "livescore_id": self.ls_id or "",
        }
        sig = (meta["live_source"], meta["score_source"], meta["flashscore_id"],
               meta["livescore_id"], meta["live_sources_used"])
        if sig == self._meta_sig:
            return
        try:
            # one row per match: rewritten when a source is found / switched later
            if self._meta_sig is None:
                self.db.insert_meta(meta)
            else:
                self.db.replace_meta(meta)
            self._meta_sig = sig
        except Exception as e:
            self.log("meta write err", repr(e)[:120])

    def final_footer(self):
        static = {"match_id": self.mid, "home_team": self.base.get("Team A", ""),
                  "away_team": self.base.get("Team B", "")}
        _cat = (self.event.get("sport") or {}).get("category") or {}
        static["country"] = _cat.get("name") or ""
        static["league"] = (_cat.get("tournament") or {}).get("name") or ""
        for k in ("home_form_pct", "away_form_pct"):
            v = self.form_pct.get(k)
            static[k] = str(v).replace("%", "") if v else "N/A"
        for k in ("home_recent_form", "away_recent_form"):
            static[k] = (self.recent_form or {}).get(k) or "N/A"
        for k in ("win_prob_home", "win_prob_draw", "win_prob_away"):
            static[k] = (self.win_prob or {}).get(k, "N/A")
        static["h2h_previous_meetings"] = self.h2h_text or "N/A"
        # lineups / formations from gismo when the competition has coverage
        lu = self.lineups or {}
        for side in ("home", "away"):
            s = lu.get(side) or {}
            static[f"{side}_formation"] = s.get("formation") or "N/A"
            if s.get("starting"):
                # gismo's own line (matchpos G/D/M/F) wins over the position name
                arr = [{"name": p.get("name"), "no": p.get("shirt"), "pos": p.get("position"),
                        "line": lineup_norm.position_line(p.get("matchpos"))}
                       for p in s.get("starting") or []]
                static[f"{side}_lineup"] = json.dumps(arr, ensure_ascii=False)
                subs = [{"name": p.get("name"), "no": p.get("shirt"), "pos": p.get("position")}
                        for p in s.get("substitutes") or []]
                static[f"{side}_substitutes"] = json.dumps(subs, ensure_ascii=False)
            else:
                static.setdefault(f"{side}_lineup", "N/A")
                static.setdefault(f"{side}_substitutes", "N/A")
        if not lu and not self.ext_lineups:
            try:
                self._poll_lineups()
            except Exception as e:
                self.log("external lineups err:", repr(e)[:120])
        try:
            self._poll_ext_context(final=True)
        except Exception as e:
            self.log("external context footer err:", repr(e)[:120])
        if lu:
            static["lineup_source"] = "gismo_api"
        elif self.ext_lineups:
            static.update(self.ext_lineups)
            static["lineup_source"] = self.ext_lineup_source or "livescore"
        else:
            static["lineup_source"] = "none"
        lineup_norm.enrich_static(static)
        for k in ("referee", "venue", "venue_town", "home_missing_players",
                  "away_missing_players"):
            if self.ext_detail.get(k) and not static.get(k):
                static[k] = self.ext_detail[k]
        if self.ht_score_home is not None:
            static["ht_score_home"] = self.ht_score_home
        if self.ht_score_away is not None:
            static["ht_score_away"] = self.ht_score_away
        if self.form_source:
            static["form_source"] = self.form_source
        static["coverage_level"] = self.coverage.get("lmtsupport")
        static["live_source"] = self.live_src if (self.fs_driven and self.live_src) else "gismo"
        static["live_sources_used"] = self._live_sources_used()
        static["score_source"] = self.score_source if self.fs_driven else "gismo"
        static["flashscore_id"] = self.fs_id or "N/A"
        static["livescore_id"] = self.ls_id or "N/A"
        static["final_score_home"] = self.score[0] if hasattr(self, "score") else "N/A"
        static["final_score_away"] = self.score[1] if hasattr(self, "score") else "N/A"
        # recording quality, not match data (net_quality.py)
        static.update(self.net.summary())
        if self._row_span and self._row_span[1] > self._row_span[0]:
            static["rows_per_second"] = round(
                (self.rows_written - 1) / (self._row_span[1] - self._row_span[0]), 3)
        # how often SportyBet was asked: recording details too, not match data
        static["sportybet_requests"] = sum(self.sb_http.values())
        static["sportybet_refused"] = self.sb_refused
        static["sportybet_socket_connects"] = (
            self.odds_thread.sock.stats["connects"] if self.odds_thread is not None else 0)
        minute, second = self._clock_now(time.time())
        static["final_clock"] = f"{minute}:{second} ({self.period})"
        static["match_finished"] = bool(self.finished)
        try:
            self.db.insert_static(static)
        except Exception as e:
            self.log("footer err", repr(e)[:160])


_EXT_RANK = {"1st half": 1, "halftime": 2, "2nd half": 3, "extra time": 4, "penalties": 5}


def _ext_progress(c):
    """(stage rank, goals) of an external core dict, to spot a source lagging behind."""
    rank = 6 if c.get("finished") else _EXT_RANK.get(c.get("stage") or "", 0)
    return rank, (c.get("score_home") or 0) + (c.get("score_away") or 0)


def _e_min_match(raw, parsed):
    """time match helper for event X/Y lookup."""
    try:
        rt = raw.get("time")
        pm = parsed.get("event_minute") or ""
        m = re.match(r"(\d+)", str(pm))
        return rt is not None and int(rt) == int(m.group(1)) and (raw.get("name") or raw.get("type")) == parsed.get("event_type")
    except Exception:
        return False


def main(argv=None):
    ap = argparse.ArgumentParser(description="API-only live snapshot runner (no Chrome)")
    ap.add_argument("match", help="match id or SportyBet match URL")
    ap.add_argument("--max-seconds", type=float, default=None)
    ap.add_argument("--tick", type=float, default=1.0)
    ap.add_argument("--out-dir", default=None)
    ap.add_argument("--no-socket", action="store_true", help="gismo only (no live odds)")
    ap.add_argument("--no-stop-on-finish", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args(argv)
    sc = ApiLiveScraper(a.match, out_dir=a.out_dir, tick=a.tick,
                        verbose=not a.quiet, socket_enabled=not a.no_socket)
    sc.run(max_seconds=a.max_seconds, stop_when_finished=not a.no_stop_on_finish)
    return sc


if __name__ == "__main__":
    main()
