"""How good this PC's internet connection is, for the net_* columns of every row.

RECORDING QUALITY, NOT MATCH DATA: net_latency_ms, net_ok, net_status and
src_latency_ms (and the footer's net_* / rows_per_second) say how far a recording
can be trusted.  Do not use them as ML features: they know nothing about the
match, but can correlate with it by accident (time of day, evening wifi load).

A light probe times one tiny request (HTTP 204, no body) to a neutral host over an
already open connection, i.e. one round trip.  It is not a bandwidth test.  All
runner processes share one result through source_breaker's locked state files: one
of them probes, the others read; if it goes away another one takes over.

    net_latency_ms  round trip of the latest probe; NULL when it got no answer
    net_status      good | slow | down, changed only by CONFIRM probes in a row
    net_ok          net_status == 'good'
All three are NULL without a result from the last FRESH seconds.  Data sites play
no part in this: a rate limit or a dead site cannot mark the network as down.
"""
from __future__ import annotations

import http.client
import ssl
import threading
import time
import uuid
from datetime import datetime

from Database.Get_data.sportybet_api import source_breaker as sb

KEY = "net_probe"
# two operators: after a failed probe the other one is asked, so an outage of a
# single host does not look like an outage of the connection
HOSTS = (("www.google.com", "/generate_204"), ("cp.cloudflare.com", "/generate_204"))
# Measured on the university wifi, 2026-12-29 morning: median 96-101 ms, p90
# 250-270 ms, single spikes to 1.1 s (hence CONFIRM).
SLOW_MS = 400.0         # a round trip above this counts as slow
CONFIRM = 2             # probes in a row needed to change net_status
INTERVAL = 6.0          # s between probes
RETRY = 2.0             # s until the next probe after a bad one
TIMEOUT = 3.0           # s without an answer = failed probe
DEADLINE = 5.0          # s for a whole probe including DNS + connect
LEASE = 15.0            # s; a silent prober is replaced after this
FRESH = 20.0            # s; older results are not used (NULL)

_RANK = {"good": 0, "slow": 1, "down": 2}
_NAME = {v: k for k, v in _RANK.items()}


def _get_204(conn, path):
    conn.request("GET", path, headers={"User-Agent": "Mozilla/5.0"})
    r = conn.getresponse()
    r.read()
    if r.status != 204:
        raise OSError(f"unexpected HTTP {r.status}")      # e.g. a wifi login page


def round_trip(host, path, conn, ctx):
    """(milliseconds, open connection) of one request; raises when unreachable."""
    for _ in range(2):
        opened = conn is None
        if opened:
            conn = http.client.HTTPSConnection(host, timeout=TIMEOUT, context=ctx)
            conn.connect()
            _get_204(conn, path)            # setting up TLS is not a round trip: do not time it
        t = time.perf_counter()
        try:
            _get_204(conn, path)
            return (time.perf_counter() - t) * 1000.0, conn
        except (http.client.HTTPException, ConnectionError, ssl.SSLError):
            conn.close()
            conn = None
            if opened:
                raise
    raise OSError("unreachable")


def next_status(status, recent):
    """net_status after the ranks `recent` (oldest first): it moves only as far as
    CONFIRM probes in a row agree on, so one odd probe never changes it."""
    if status is None and recent and recent[-1] == 0:
        return "good"
    if len(recent) < CONFIRM:
        return status
    last = recent[-CONFIRM:]
    now = _RANK.get(status, 0)
    if min(last) > now:
        return _NAME[min(last)]
    if max(last) < now:
        return _NAME[max(last)]
    return status


class NetMonitor:
    """Background probe / reader of the shared result.  columns() never blocks."""

    def __init__(self, log=print):
        self._log = log
        self._me = uuid.uuid4().hex
        self._host = 0
        self._conn = None
        self._ctx = None
        self._local = {}            # used when the shared state file is unusable
        self._shown = {}
        self._stop = threading.Event()
        self._lat = []
        self._ok = [0, 0]
        self.probes = 0

    def start(self):
        threading.Thread(target=self._run, name="net", daemon=True).start()

    def stop(self):
        self._stop.set()

    # ------------------------------------------------------------ shared state
    def _shared(self, fn):
        out = sb._transact(KEY, fn, None)
        return fn(self._local)[0] if out is None else out

    def _claim(self):
        def fn(st):
            now = time.time()
            if st.get("owner") != self._me and now < st.get("lease", 0) <= now + LEASE:
                return False, False
            st.update(owner=self._me, lease=now + LEASE)
            return True, True
        return self._shared(fn)

    def _publish(self, ms):
        def fn(st):
            now = time.time()
            if st.get("owner") != self._me:
                return dict(st), False
            old = st.get("status")
            if not 0 <= now - st.get("at", 0) <= FRESH:
                st.update(status=None, recent=[])
            rank = 2 if ms is None else 1 if ms > SLOW_MS else 0
            st["recent"] = (st.get("recent") or [])[-(CONFIRM - 1):] + [rank]
            st["status"] = next_status(st.get("status"), st["recent"])
            st.update(at=now, ms=None if ms is None else round(ms, 1), lease=now + LEASE)
            if st["status"] != old:
                self._log(f"[NET {datetime.now():%H:%M:%S}] {old} -> {st['status']} "
                          f"({'no answer' if ms is None else f'{ms:.0f} ms'})")
            return dict(st), True
        return self._shared(fn)

    def _release(self):
        def fn(st):
            if st.get("owner") != self._me:
                return True, False
            st["lease"] = 0
            return True, True
        self._shared(fn)

    # ------------------------------------------------------------ probing
    def _probe(self):
        """Round trip in ms, or None.  A lookup or connect that hangs is abandoned."""
        self.probes += 1
        box = {}
        host, path = HOSTS[self._host]
        conn, self._conn = self._conn, None

        def work():
            try:
                self._ctx = self._ctx or ssl.create_default_context()
                box["ms"], box["conn"] = round_trip(host, path, conn, self._ctx)
            except Exception as e:
                box["err"] = e
        t = threading.Thread(target=work, name="net-probe", daemon=True)
        t.start()
        t.join(DEADLINE)
        if not t.is_alive() and "ms" in box:
            self._conn = box["conn"]
            return box["ms"]
        self._host = (self._host + 1) % len(HOSTS)
        return None

    def _run(self):
        while not self._stop.is_set():
            wait = RETRY
            try:
                if self._claim():
                    self._shown = st = self._publish(self._probe())
                    if (st.get("recent") or [2])[-1] == 0:
                        wait = INTERVAL
                else:
                    self._shown = sb._read(KEY)
            except Exception as e:
                self._log("network probe err:", repr(e)[:120])
            self._stop.wait(wait)
        try:
            self._release()
        except Exception:
            pass

    # ------------------------------------------------------------ row / footer values
    def columns(self):
        st = self._shown
        if not st.get("at") or not -2 <= time.time() - st["at"] <= FRESH:
            return {"net_latency_ms": None, "net_ok": None, "net_status": None}
        status = st.get("status")
        return {"net_latency_ms": st.get("ms"), "net_status": status,
                "net_ok": None if status is None else status == "good"}

    def note(self, row):
        """Count a written row for the footer (rows are one second apart)."""
        if row.get("net_latency_ms") is not None:
            self._lat.append(row["net_latency_ms"])
        if row.get("net_ok") is not None:
            self._ok[0] += bool(row["net_ok"])
            self._ok[1] += 1

    def summary(self):
        v = sorted(self._lat)
        return {
            "net_latency_avg_ms": round(sum(v) / len(v), 1) if v else None,
            "net_latency_p95_ms": float(v[min(len(v) - 1, int(0.95 * len(v)))]) if v else None,
            "net_ok_pct": round(100.0 * self._ok[0] / self._ok[1], 1) if self._ok[1] else None,
        }
