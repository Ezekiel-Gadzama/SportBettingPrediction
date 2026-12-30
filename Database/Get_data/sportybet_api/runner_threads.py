"""Thread helpers for live_runner: the row loop must never wait for the network or the disk.

  StateLock  guards the scraper state.  Poll methods run with it held and give it
             up around every network call, so the row loop waits only for the few
             ms a poll needs to apply its answer.
  DbWriter   owns the DuckDB connection; every write runs on its one thread.
  Timing     request latency per source and rows/s, logged every few minutes.
"""
from __future__ import annotations

import queue
import statistics
import threading
import time
from collections import deque
from contextlib import contextmanager
from datetime import datetime


class LaneStop(BaseException):
    """Raised inside a poll thread after shutdown began: drop the late answer.

    BaseException so that the polls' own ``except Exception`` cannot swallow it
    (a late answer must not count as a source failure or touch the footer)."""


class StateLock:
    """Re-entrant lock that its owner can give up for the length of a block."""

    def __init__(self):
        self._lock = threading.RLock()
        self._mine = threading.local()

    def __enter__(self):
        self._lock.acquire()
        self._mine.n = getattr(self._mine, "n", 0) + 1
        return self

    def __exit__(self, *exc):
        self._mine.n -= 1
        self._lock.release()

    @contextmanager
    def released(self):
        n = getattr(self._mine, "n", 0)
        self._mine.n = 0
        for _ in range(n):
            self._lock.release()
        try:
            yield
        finally:
            for _ in range(n):
                self._lock.acquire()
            self._mine.n = n


class DbWriter:
    """LiveDB look-alike that queues every write for one writer thread.

    Opening errors are raised in the constructor, as LiveDB itself does."""

    def __init__(self, factory, log):
        self._q = queue.SimpleQueue()
        self._log = log
        self._ready = threading.Event()
        self._error = None
        self._closed = False
        self.path = None
        self.failed = 0
        self.busy = self.slowest = 0.0
        self.backlog = 0
        self._t = threading.Thread(target=self._run, args=(factory,), name="db", daemon=True)
        self._t.start()
        self._ready.wait()
        if self._error is not None:
            raise self._error

    def _run(self, factory):
        try:
            db = factory()
            self.path = db.path
        except BaseException as e:  # noqa: BLE001 - handed to the constructor
            self._error = e
            return
        finally:
            self._ready.set()
        while True:
            item = self._q.get()
            if item is None:
                break
            t = time.perf_counter()
            try:
                getattr(db, item[0])(item[1])
            except Exception as e:  # noqa: BLE001
                self.failed += 1
                if self.failed <= 3 or self.failed % 60 == 0:
                    self._log(f"db {item[0]} failed ({self.failed}x):", repr(e)[:200])
            d = time.perf_counter() - t
            self.busy += d
            self.slowest = max(self.slowest, d)
        db.close()

    def _put(self, name, arg):
        if self._closed:
            return
        self._q.put((name, arg))
        self.backlog = max(self.backlog, self._q.qsize())

    def insert_snapshot(self, row):
        self._put("insert_snapshot", row)

    def insert_event(self, row):
        self._put("insert_event", row)

    def insert_static(self, row):
        self._put("insert_static", row)

    def insert_meta(self, row):
        self._put("insert_meta", row)

    def replace_meta(self, row):
        self._put("replace_meta", row)

    def close(self):
        """Write everything still queued, then close the database."""
        if not self._closed:
            self._closed = True
            self._q.put(None)
        self._t.join()

    def take_stats(self):
        out = (self.busy, self.slowest, self.backlog)
        self.busy = self.slowest = 0.0
        self.backlog = 0
        return out


def _pct(values, p):
    return values[min(len(values) - 1, int(p * len(values)))]


class Timing:
    """Light counters; report() logs one line and starts a new window."""

    RECENT = 20.0       # s of requests behind src_latency_ms

    def __init__(self, log, every=300.0):
        self._log = log
        self.every = every
        self._lock = threading.Lock()
        self._last = deque(maxlen=300)
        self._reset()

    def _reset(self):
        self.t0 = time.time()
        self.rows = self.missed = 0
        self.build = []
        self.calls = {}
        self.fails = {}

    def add(self, source, seconds, ok):
        with self._lock:
            self.calls.setdefault(source, []).append(seconds)
            if not source.endswith("_lookup"):      # a lookup is several requests
                self._last.append((time.time(), seconds))
            if not ok:
                self.fails[source] = self.fails.get(source, 0) + 1

    def recent_median_ms(self):
        """Median latency of the data requests of the last RECENT s (failed ones
        included: they were waited for too), or None when there were none."""
        since = time.time() - self.RECENT
        with self._lock:
            v = [s for t, s in self._last if t >= since]
        return round(statistics.median(v) * 1000.0, 1) if v else None

    def row(self, build_seconds, missed):
        self.rows += 1
        self.missed += missed
        self.build.append(build_seconds)

    def report(self, db=None, final=False, extra=""):
        now = time.time()
        if not final and now - self.t0 < self.every:
            return
        with self._lock:
            calls, fails = self.calls, self.fails
            rows, missed, build, span = self.rows, self.missed, sorted(self.build), now - self.t0
            self._reset()
        if not rows:
            return
        parts = [f"[TIMING {datetime.now():%H:%M:%S}] {span:.0f}s rows={rows} ({rows / span:.3f}/s) "
                 f"missed={missed} build p50={_pct(build, .5) * 1000:.0f}ms max={build[-1] * 1000:.0f}ms"]
        if db is not None:
            busy, slowest, backlog = db.take_stats()
            parts.append(f"db busy={busy:.1f}s max={slowest:.1f}s queue={backlog} failed={db.failed}")
        for src in sorted(calls):
            v = sorted(calls[src])
            parts.append(f"{src} n={len(v)} p50={_pct(v, .5):.2f} p95={_pct(v, .95):.2f} "
                         f"max={v[-1]:.2f} fail={fails.get(src, 0)}")
        if extra:
            parts.append(extra)
        self._log(" | ".join(parts))
