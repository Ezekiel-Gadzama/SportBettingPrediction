"""Winline data_ng websocket — partial binary decode for score/clock/sr id."""
from __future__ import annotations

import gzip
import re
import threading
import time
import zlib

try:
    import websocket
except ImportError as e:
    raise ImportError("winline_socket needs websocket-client") from e

from Database.Get_data.sportybet_api import source_breaker as sb

URL = "wss://wss.winline.ru/data_ng?client=newsite&nb=true"
HEADERS = [
    "Origin: https://winline.ru",
    "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
]
_INIT = ("lang", "RU", "data", "WINLINE", "GET_DATE")


def _inflate(data: bytes) -> bytes:
    if data[:2] == b"\x1f\x8b":
        return gzip.decompress(data)
    for wbits in (zlib.MAX_WBITS, -zlib.MAX_WBITS):
        try:
            return zlib.decompress(data, wbits)
        except Exception:
            continue
    return data


def _lp_strings(data: bytes) -> list[tuple[int, str]]:
    i, n, out = 0, len(data), []
    while i + 2 <= n:
        ln = int.from_bytes(data[i: i + 2], "little")
        if 1 <= ln <= 70 and i + 2 + ln <= n:
            chunk = data[i + 2: i + 2 + ln]
            try:
                s = chunk.decode("utf-8")
            except UnicodeDecodeError:
                i += 1
                continue
            if s.isprintable():
                out.append((i, s))
                i += 2 + ln
                continue
        i += 1
    return out


def patch_for_match(data: bytes, match_id: str) -> dict | None:
    """Partial binary decode for score/clock, matched to this match's entry.

    The data_ng feed carries a list of many matches, so the id must be located
    and the score/clock taken from the entry that FOLLOWS the id in the byte
    stream (the id header precedes the match's own fields).  Reading the last
    score/clock in the whole fragment would pick a different match.
    """
    mid = str(match_id)
    try:
        mid_int = int(mid)
    except ValueError:
        mid_int = None
    pos = None
    if mid_int is not None:
        for needle in (mid_int.to_bytes(4, "little"), mid_int.to_bytes(4, "big")):
            p = data.find(needle)
            if p >= 0:
                pos = p
                break
    if pos is None:
        p = data.find(mid.encode("utf-8", errors="ignore"))
        if p < 0:
            return None
        pos = p
    strings = _lp_strings(data)
    # score/clock strings at or after the id, nearest first (offsets increase)
    scores = [s for off, s in strings
              if off >= pos and re.match(r"^\d{1,2}:\d{1,2}$", s)]
    clocks = [s for off, s in strings
              if off >= pos and (re.match(r"^[12]Т", s) or s in ("Перерыв", "HT"))]
    out = {"source": "winline"}
    if scores:
        m = re.match(r"(\d+):(\d+)", scores[0])
        if m:
            out["score_home"], out["score_away"] = int(m.group(1)), int(m.group(2))
    if clocks:
        c = clocks[0]
        if c.startswith("1Т"):
            out["stage"] = "1st half"
            out["clock_raw"] = c[2:] or c
        elif c.startswith("2Т"):
            out["stage"] = "2nd half"
            out["clock_raw"] = c[2:] or c
        elif c == "Перерыв":
            out["stage"] = "halftime"
    if len(out) <= 1:
        return None
    return out


class WinlineSocket(threading.Thread):
    def __init__(self, match_id: str, on_patch, *, logger=None, stop_event=None):
        super().__init__(daemon=True, name="winline-ws")
        self.match_id = str(match_id)
        self.on_patch = on_patch
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()
        self.err = None

    def stop(self):
        self.stop_evt.set()

    def run(self):
        while not self.stop_evt.is_set():
            if not sb.allow(sb.WINLINE):
                self.stop_evt.wait(5)
                continue
            ws = None
            try:
                ws = websocket.create_connection(URL, timeout=15, header=HEADERS)
                for cmd in _INIT:
                    ws.send(cmd)
                ws.settimeout(1.0)
                while not self.stop_evt.is_set():
                    try:
                        opcode, raw = ws.recv_data()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if opcode in (websocket.ABNF.OPCODE_PING, websocket.ABNF.OPCODE_PONG):
                        continue
                    if not isinstance(raw, (bytes, bytearray)):
                        continue
                    data = _inflate(bytes(raw))
                    patch = patch_for_match(data, self.match_id)
                    if patch:
                        patch["at"] = time.time()
                        self.on_patch(patch)
                        sb.success(sb.WINLINE)
            except Exception as e:
                self.err = repr(e)[:200]
                sb.failure(sb.WINLINE, e)
                self.log("winline ws:", self.err)
                self.stop_evt.wait(3)
            finally:
                try:
                    if ws:
                        ws.close()
                except Exception:
                    pass