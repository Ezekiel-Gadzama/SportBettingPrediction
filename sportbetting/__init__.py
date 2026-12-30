"""SportBettingPrediction — shared libraries for live recording and arbitrage.

Layout
------
core/       bookmakers, canonical markets, event matching
feeds/      per-book odds transports (websocket preferred, REST fallback)
arbitrage/  detection, persistence, long-run site-set analysis
recording/  thin aliases to the existing ML live scrapers (unchanged paths)

Existing entry points (``run_full_pipeline.py``, ``live_runner.py``) stay where
they are; new code should import from ``sportbetting`` when possible.
"""
from __future__ import annotations

__version__ = "0.1.0"