"""Dev-only lane disables for failover drills (env SOURCE_CHAOS_DISABLE).

Comma-separated source ids matching source_registry / live_runner lane names,
e.g. flashscore_push,msport,gismo,betway,goal,winline,sportradar_ws.

Never set in production; unset before normal runs.
"""
from __future__ import annotations

import os


def _disabled() -> set[str]:
    raw = os.environ.get("SOURCE_CHAOS_DISABLE", "") or ""
    return {s.strip().lower() for s in raw.split(",") if s.strip()}


def lane_disabled(source: str) -> bool:
    """True when `source` is force-disabled for a failover drill."""
    return str(source or "").lower() in _disabled()
