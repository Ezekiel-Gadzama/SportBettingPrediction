"""FlashScore fsdatacentre push (WebSocket) for faster score / clock than dc_1 poll."""
from __future__ import annotations

import base64
import json
import random
import threading
import time
import zlib

try:
    import websocket
except ImportError as e:
    raise ImportError("flashscore_push needs websocket-client") from e

from Database.Get_data.sportybet_api import flashscore_api
from Database.Get_data.sportybet_api import source_breaker as sb

NS = "/fs/fs3_"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")
ES, EQ, EV, FD = "\x7f", "\x19", "\x1e", "\x1f"
ESC = {ES: "\x01", EV: "\x02", FD: "\x03", "\0": "\x04", "\n": "\x05", "\r": "\x06", '"': "\x07",
       "\\": "\x08", "!": "\x09", EQ: "\x0b"}
UNESC = {v: k for k, v in ESC.items()}
OPS = {"\x01": "SUBSCRIBE", "\x03": "PUBLISH"}
H_SUBJECT, H_CONTENT = "\x01", "\x02"
H_SEQ, H_EPOCH, H_CLIENT, H_SESSION = "\x03", "\x04", "\x05", "\x06"
H_ERR, H_TS, H_KEEP, H_HISTORY = "\x0b", "\x0e", "\x14", "("
INT_HEADERS = {H_SEQ, H_EPOCH, H_CLIENT, H_SESSION, H_ERR, H_TS, "\x11", "\x15", H_KEEP, "$", "-", ".", "/"}


def _esc(s):
    return "".join(FD + ESC[c] if c in ESC else c for c in s)


def _unesc(s):
    out, i = [], 0
    while i < len(s):
        if s[i] == FD and i + 1 < len(s):
            out.append(UNESC.get(s[i + 1], s[i + 1]))
            i += 2
        else:
            out.append(s[i])
            i += 1
    return "".join(out)


def _enc_int(n):
    if n < 128:
        return _esc(chr(n))
    k = 4 if n >> 24 else 3 if n >> 16 else 2
    bits = format(n, f"0{8 * k}b")
    bits += "0" * (-len(bits) % 7)
    return "".join(_esc(chr(int(bits[i:i + 7], 2))) for i in range(0, len(bits), 7))


def _dec_int(s):
    s = _unesc(s)
    if len(s) == 1:
        return ord(s)
    bits = "".join(format(ord(c), "07b") for c in s)
    return int(bits[:len(bits) // 8 * 8], 2)


def _body(content):
    if content.startswith("c__"):
        raw = base64.b64decode(content[3:])
        for w in (15, 47, -15):
            try:
                return zlib.decompress(raw, w).decode("utf-8", "replace")
            except zlib.error:
                continue
        return content[:200]
    return content


def _parse_fields(text):
    fields = {}
    for kv in (text or "").replace("~", "¬").split("¬"):
        if "÷" in kv:
            k, v = kv.split("÷", 1)
            fields[k] = v
    return fields


def core_from_fields(f: dict, *, fs_id: str) -> dict:
    """Same shape as flashscore_api.core."""
    stage = flashscore_api.STAGE.get(f.get("DB") or f.get("AB") or "", "")
    if f.get("AG") is not None or f.get("AH") is not None:
        sh, sa = f.get("AG"), f.get("AH")
    else:
        sh, sa = f.get("DE"), f.get("DF")
    return {
        "status": flashscore_api._int(f.get("DA")),
        "stage_code": f.get("DB") or f.get("AB"),
        "stage": stage,
        "stage_start": flashscore_api._int(f.get("DD")),
        "kickoff": flashscore_api._int(f.get("DC")),
        "score_home": flashscore_api._int(sh),
        "score_away": flashscore_api._int(sa),
        "finished": f.get("DA") == "3" or stage in flashscore_api.DEAD_STAGES,
        "fs_id": fs_id,
        "source": "flashscore_push",
    }


class FlashScorePushLane(threading.Thread):
    def __init__(self, fs_id: str, on_core, *, logger=None, stop_event=None, server=None):
        super().__init__(daemon=True, name="flashscore-push")
        self.fs_id = fs_id
        self.on_core = on_core
        self.log = logger or (lambda *a: None)
        self.stop_evt = stop_event or threading.Event()
        self.server = server or random.randint(1, 10)

    def stop(self):
        self.stop_evt.set()

    def _topics(self):
        g = f"{NS}g_1_{self.fs_id}"
        return [NS + "service", NS + "sys_1", NS + "u_1_1", NS + "ul_1_2", g]

    def run(self):
        while not self.stop_evt.is_set():
            if not sb.allow(sb.FLASHSCORE_PUSH):
                self.stop_evt.wait(5)
                continue
            ws = None
            try:
                url = f"wss://p{self.server}tt2.fsdatacentre.com:443/WebSocketConnection-Secure"
                ws = websocket.create_connection(url, timeout=15, origin="https://www.flashscore.com",
                                                 header=[f"User-Agent: {UA}"])
                msg = ""
                for i, t in enumerate(self._topics()):
                    m = "\x01" + H_SUBJECT + _esc(t) + EV + H_CLIENT + _enc_int(8) + EV
                    m += H_HISTORY + _enc_int(60) + EV
                    if i == 0:
                        m += "#PushClient WebSocket Client v5.1.3" + EV + "$" + _enc_int(1) + EV
                    m += "-" + _enc_int(2) + EV + ES
                    msg += m
                ws.send(msg)
                ws.settimeout(1.0)
                while not self.stop_evt.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8", "replace")
                    for part in raw.replace(EQ, "").split(ES):
                        if not part or part[0] != "\x03":
                            continue
                        h = {}
                        for seg in part[1:].split(EV):
                            if seg:
                                h[seg[0]] = (_dec_int(seg[1:]) if seg[0] in INT_HEADERS and len(seg) > 1
                                              else _unesc(seg[1:]))
                        content = _body(h.get(H_CONTENT, "") or "")
                        f = _parse_fields(content)
                        if f.get("AA") and f.get("AA") != self.fs_id and self.fs_id not in (h.get(H_SUBJECT) or ""):
                            continue
                        if not any(f.get(k) is not None for k in ("AG", "AH", "DE", "DF", "DB", "AB", "AC", "DD")):
                            continue
                        core = core_from_fields(f, fs_id=self.fs_id)
                        core["at"] = time.time()
                        self.on_core(core)
                        sb.success(sb.FLASHSCORE_PUSH)
            except Exception as e:
                sb.failure(sb.FLASHSCORE_PUSH, e)
                self.log("flashscore push:", repr(e)[:160])
                self.stop_evt.wait(3)
            finally:
                try:
                    if ws:
                        ws.close()
                except Exception:
                    pass