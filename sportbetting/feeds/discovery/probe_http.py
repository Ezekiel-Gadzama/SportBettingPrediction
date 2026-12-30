"""Fetch bookmaker JS/HTML and grep for API / websocket patterns."""
from __future__ import annotations

import re
from dataclasses import dataclass, field

from curl_cffi import requests as creq

_PATTERNS = [
    re.compile(r"wss?://[a-zA-Z0-9._/-]+", re.I),
    re.compile(r"/factsCenter/[a-zA-Z0-9/_-]+"),
    re.compile(r"/facts-center/[a-zA-Z0-9/_-]+"),
    re.compile(r"alive-[a-z.-]+\.com"),
    re.compile(r"wsng\.[a-z.-]+"),
    re.compile(r"socket\.io/\?[^\"'\s]+"),
    re.compile(r"/api/[a-zA-Z0-9/_-]+(?:Events|event|odds|markets)"),
]


@dataclass
class ProbeHit:
    url: str
    status: int
    hits: list[str] = field(default_factory=list)
    error: str = ""


def probe_page(url: str, *, timeout: int = 25) -> ProbeHit:
    out = ProbeHit(url=url, status=0)
    try:
        r = creq.get(
            url,
            impersonate="chrome",
            timeout=timeout,
            headers={
                "Accept": "text/html,application/xhtml+xml",
                "Accept-Language": "en-US,en;q=0.9",
            },
        )
        out.status = r.status_code
        text = r.text
        seen: set[str] = set()
        for pat in _PATTERNS:
            for m in pat.findall(text):
                if m not in seen:
                    seen.add(m)
                    out.hits.append(m)
        out.hits.sort()
    except Exception as e:
        out.error = repr(e)[:300]
    return out


def probe_script(script_url: str, *, timeout: int = 25) -> list[str]:
    """Grep one JS bundle (absolute URL)."""
    hits: set[str] = set()
    r = creq.get(script_url, impersonate="chrome", timeout=timeout)
    if r.status_code != 200:
        return []
    for pat in _PATTERNS:
        hits.update(pat.findall(r.text))
    return sorted(hits)