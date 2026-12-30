"""Shared cooldown (circuit breaker) for data sources that have a fallback.

SportyBet rate-limits per IP (factsCenter bizCode 19411) and ~20 runner
processes share that IP, so the state lives in one small JSON file per source
under STATE_DIR and every process sees the same breaker:

    ok --fail--> confirming (1..4 failures, counted >= CONFIRM_GAP s apart)
       --5th failure--> cooldown (COOLDOWNS[level]: 2 -> 4 -> 8 -> 15 min)
       --expired--> probing: ONE process (lease PROBE_LEASE s) calls the source
                    again, everybody else keeps the fallback
       --5 probe failures--> cooldown, level + 1
    any success (any process, any state) --> ok, level reset

A refusal (HTTP 403 / 429) from SportyBet is different: CloudFront has blocked this
address, for every endpoint.  The FIRST one closes all SPORTYBET keys together
(shared key BLOCK: 10 -> 20 -> 40 -> 60 min), then one process may try one request.
The odds socket is another host, so it has the same rule under its own key SOCKET.

Only source-level failures count (network / timeout / HTTP / non-JSON /
bizCode 19411).  A per-match answer (other factsCenter bizCodes, gismo
"exception" docs, HTTP 404) proves nothing about the source and is ignored.

Usage::

    from Database.Get_data.sportybet_api import source_breaker as sb
    try:
        ev = sb.call("sportybet_factscenter", api_data.factscenter_event, mid)
    except sb.CoolingDown:
        ...  # use the fallback, do not call the source
    except Exception:
        ...  # failed (already recorded); fallback too

Tests point STATE_DIR (or env SOURCE_BREAKER_DIR) at a scratch folder.
If the state file cannot be used the breaker fails open (calls allowed).
"""
from __future__ import annotations

import json
import os
import re
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
STATE_DIR = Path(os.environ.get("SOURCE_BREAKER_DIR") or ROOT / ".cache" / "source_breaker")

FACTSCENTER = "sportybet_factscenter"
LIVELIST = "sportybet_livelist"
UPCOMING = "sportybet_upcoming"
SPORTYBET = (FACTSCENTER, LIVELIST, UPCOMING)       # www.sportybet.com: refused together
BLOCK = "sportybet_block"
SOCKET = "sportybet_socket"         # alive-ng.sportybet.com
FLASHSCORE = "flashscore"
FLASHSCORE_PUSH = "flashscore_push"
LIVESCORE = "livescore"
GISMO = "gismo"
MSPORT = "msport"
MOZZART = "mozzart"
BETWAY = "betway"
GOAL = "goal"
WINLINE = "winline"
SPORTRADAR_WS = "sportradar_ws"

FAILS = 5                           # failures in a row that confirm the source is down
CONFIRM_GAP = 3.0                   # s; failures closer together count once
COOLDOWNS = (120, 240, 480, 900)    # s, escalating per failed probe round
REFUSED_COOLDOWNS = (600, 1200, 2400, 3600)     # s, after an HTTP 403 / 429
PROBE_LEASE = 60.0                  # s; a silent prober loses the probe to another process
LOCK_TIMEOUT = 3.0

_PID = os.getpid()
_told = {}                          # key -> cooldown 'until' already logged by this process
_broken = [False]


class CoolingDown(RuntimeError):
    """The source is cooling down (or another process is probing it): use the fallback."""


def _log(msg):
    line = f"[BREAKER {datetime.now():%H:%M:%S}] {msg}"
    print(line, flush=True)
    try:
        p = Path(STATE_DIR) / "transitions.log"
        if p.exists() and p.stat().st_size > 2_000_000:
            os.replace(p, p.with_suffix(".log.1"))
        with open(p, "a", encoding="utf-8") as f:
            f.write(f"{line} pid={_PID}\n")
    except OSError:
        pass


_REFUSED = re.compile(r"\b(?:HTTP(?: Error)?|status(?: code)?)[ :=]*(?:403|429)\b", re.I)


def is_refusal(e) -> bool:
    """True for HTTP 403 / 429: the server refuses this address, asking again makes it worse."""
    return not isinstance(e, CoolingDown) and bool(_REFUSED.search(str(e)))


def is_source_error(e) -> bool:
    """True for a failure that says the source itself is down / rate-limited."""
    if isinstance(e, CoolingDown):
        return False
    msg = str(e)
    if "bizCode" in msg:
        return "19411" in msg or "rate limit" in msg.lower()
    if "gismo" in msg and ("exception" in msg or "empty doc" in msg):
        return False
    return "HTTP 404" not in msg and "HTTP Error 404" not in msg


# ---------------------------------------------------------------- state file
def _lock_byte(fd, lock):
    os.lseek(fd, 0, 0)
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(fd, msvcrt.LK_NBLCK if lock else msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(fd, (fcntl.LOCK_EX | fcntl.LOCK_NB) if lock else fcntl.LOCK_UN)


@contextmanager
def _locked(key):
    """OS byte-range lock on <key>.lock: released by the OS if the holder crashes."""
    d = Path(STATE_DIR)
    d.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(d / f"{key}.lock"), os.O_RDWR | os.O_CREAT)
    try:
        deadline = time.time() + LOCK_TIMEOUT
        while True:
            try:
                _lock_byte(fd, True)
                break
            except OSError:
                if time.time() > deadline:
                    raise TimeoutError(f"source_breaker lock {key}")
                time.sleep(0.01)
        try:
            yield
        finally:
            try:
                _lock_byte(fd, False)
            except OSError:
                pass
    finally:
        os.close(fd)


def _path(key):
    return Path(STATE_DIR) / f"{key}.json"


def _read(key):
    for _ in range(5):
        try:
            return json.loads(_path(key).read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        except (OSError, ValueError):
            time.sleep(0.02)
    return {}


def _write(key, st):
    p = _path(key)
    tmp = p.with_name(f"{p.name}.{_PID}.tmp")
    tmp.write_text(json.dumps(st), encoding="utf-8")
    for i in range(10):
        try:
            os.replace(tmp, p)
            return
        except PermissionError:         # Windows: a reader outside the lock has it open
            time.sleep(0.02 * (i + 1))
    os.replace(tmp, p)


def _transact(key, fn, default):
    """fn(state) -> (result, changed) under the lock; IO trouble -> default (fail open)."""
    try:
        with _locked(key):
            st = _read(key)
            res, changed = fn(st)
            if changed:
                _write(key, st)
            return res
    except (OSError, TimeoutError) as e:
        if not _broken[0]:
            _broken[0] = True
            print(f"[BREAKER] state unavailable ({e!r:.120}) - breaker disabled (fail open)", flush=True)
        return default


def _cooldown(st, key, level, why):
    steps = REFUSED_COOLDOWNS if key in (BLOCK, SOCKET) else COOLDOWNS
    level = min(level, len(steps) - 1)
    dur = steps[level]
    st.update(state="cooldown", level=level, until=time.time() + dur, fails=0,
              probe_fails=0, prober=None, lease=0)
    _log(f"{key}: {why} -> COOLDOWN {dur // 60}m{dur % 60:02d}s (level {level + 1}), "
         f"until {datetime.fromtimestamp(st['until']):%H:%M:%S}; using fallback")


# ---------------------------------------------------------------- public API
def allow(key) -> bool:
    """May this process call the source now?  Claims the probe when a cooldown expired."""
    if key in SPORTYBET and not allow(BLOCK):
        return False

    def fn(st):
        state = st.get("state") or "ok"
        if state in ("ok", "confirming"):
            return True, False
        now = time.time()
        if state == "cooldown" and now < st.get("until", 0):
            if _told.get(key) != st.get("until"):
                _told[key] = st.get("until")
                _log(f"{key}: cooling down until {datetime.fromtimestamp(st['until']):%H:%M:%S} "
                     f"- not calling it, using fallback")
            return False, False
        if state == "probing" and st.get("prober") == _PID:
            return True, False
        if state == "probing" and now < st.get("lease", 0):
            return False, False
        took = state == "probing"
        st.update(state="probing", prober=_PID, lease=now + PROBE_LEASE,
                  probe_fails=st.get("probe_fails", 0) if took else 0)
        _log(f"{key}: cooldown over -> PROBING (this process, up to {FAILS} tries)"
             if not took else f"{key}: prober went silent -> this process takes over the probe")
        return True, True
    return _transact(key, fn, True)


def blocked(key) -> bool:
    """True while the source is cooling down or being probed (until a success)."""
    if key in SPORTYBET and blocked(BLOCK):
        return True
    return _transact(key, lambda st: ((st.get("state") or "ok") in ("cooldown", "probing"), False),
                     False)


def success(key):
    if key in SPORTYBET:
        success(BLOCK)

    def fn(st):
        old = st.get("state") or "ok"
        if old == "ok" and not st.get("fails"):
            return None, False
        if old == "cooldown":
            # In-flight calls that started before the cooldown must not cancel it.
            return None, False
        if old == "probing":
            _log(f"{key}: call succeeded -> RECOVERED, primary source resumes for all processes")
        elif old == "confirming":
            _log(f"{key}: call succeeded after {st.get('fails')} failure(s) -> ok")
        st.clear()
        st.update(state="ok", fails=0, level=0)
        return None, True
    _transact(key, fn, None)


def failure(key, err=None):
    """Record a failed call (ignored unless is_source_error(err))."""
    if err is not None and not is_source_error(err):
        return
    if err is not None and is_refusal(err) and (key in SPORTYBET or key == SOCKET):
        _refused(BLOCK if key in SPORTYBET else SOCKET, err)
        return

    def fn(st):
        state = st.get("state") or "ok"
        now = time.time()
        if now - st.get("last_fail", 0) < CONFIRM_GAP or state == "cooldown":
            return None, False
        st["last_fail"] = now
        st["err"] = repr(err)[:160] if err is not None else ""
        if state in ("ok", "confirming"):
            st["fails"] = st.get("fails", 0) + 1
            st["state"] = "confirming"
            if st["fails"] >= FAILS:
                _cooldown(st, key, 0, f"{FAILS} failures in a row ({st['err'][:90]})")
            else:
                _log(f"{key}: failure {st['fails']}/{FAILS}, confirming ({st['err'][:90]})")
        elif state == "probing":
            st["probe_fails"] = st.get("probe_fails", 0) + 1
            st["lease"] = now + PROBE_LEASE
            if st["probe_fails"] >= FAILS:
                _cooldown(st, key, st.get("level", 0) + 1, f"probe failed {FAILS}x")
            else:
                _log(f"{key}: probe {st['probe_fails']}/{FAILS} failed ({st['err'][:90]})")
        return None, True
    _transact(key, fn, None)


def _refused(key, err):
    """One refusal is enough.  Requests already under way when it closed count once."""
    def fn(st):
        if st.get("state") == "cooldown":
            return None, False
        level = st.get("level", 0) + 1 if st.get("state") == "probing" else 0
        st["err"] = repr(err)[:160]
        _cooldown(st, key, level, f"REFUSED ({st['err'][:90]})")
        return None, True
    _transact(key, fn, None)


def until(key) -> float:
    """Epoch at which the cooldown of `key` (or of all SportyBet requests) ends; 0 = none."""
    keys = (key, BLOCK) if key in SPORTYBET else (key,)
    sts = [_transact(k, lambda st: (dict(st), False), {}) for k in keys]
    return max((s.get("until", 0) for s in sts if s.get("state") == "cooldown"), default=0)


def call(key, fn, *args, **kwargs):
    """fn(*args, **kwargs) through the breaker; raises CoolingDown without calling."""
    if not allow(key):
        raise CoolingDown(f"{key} cooling down")
    try:
        out = fn(*args, **kwargs)
    except Exception as e:
        failure(key, e)
        raise
    success(key)
    return out


def status(key) -> dict:
    """Current state dict (for logs / tests)."""
    return _transact(key, lambda st: (dict(st), False), {})
