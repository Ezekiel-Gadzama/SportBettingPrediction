"""Chrome-free SportyBet API package.

Modules are imported explicitly, for example::

    from Database.Get_data.sportybet_api import api_data, live_matches
    from Database.Get_data.sportybet_api.odds_socket import SportyBetSocket

For convenience the most commonly used public names are also available directly
from the package (``from Database.Get_data.sportybet_api import SportyBetClient``).
They are resolved lazily, so importing this package stays light and does not
pull in optional dependencies (websocket-client, curl_cffi, selenium, ...).
See ``README.md`` in this folder for the architecture and data flow.
"""
from __future__ import annotations

from importlib import import_module

# public name -> submodule that defines it (resolved on first access only)
_LAZY_EXPORTS = {
    # live / upcoming match lists
    "get_live_football_matches": ".live_matches",
    "pick_next_live_match": ".live_matches",
    "build_match_url": ".live_matches",
    "is_srl": ".live_matches",
    "has_lmt_coverage": ".live_matches",
    "has_tracker_stats": ".live_matches",
    "get_upcoming_football_matches": ".upcoming_matches",
    "pick_earliest_upcoming": ".upcoming_matches",
    "build_upcoming_match_url": ".upcoming_matches",
    # factsCenter snapshots + Sportradar gismo helpers
    "factscenter_event": ".api_data",
    "fetch_live_snapshot": ".api_data",
    "flatten_snapshot": ".api_data",
    "gismo": ".api_data",
    "get_gismo_token": ".api_data",
    # live odds push
    "SportyBetSocket": ".odds_socket",
    # live snapshot runner
    "ApiLiveScraper": ".live_runner",
    # authenticated betting client
    "SportyBetClient": ".betting",
    "SportyBetError": ".betting",
    "SportyBetOrderError": ".betting",
    # saved gismo payloads + external context
    "save_lmt_api": ".lmt_api",
    "parse_lmt_api": ".lmt_api_parse",
    "fetch_external_context": ".external_context",
}

__all__ = sorted(_LAZY_EXPORTS)


def __getattr__(name):
    """Resolve a convenience export from its submodule on first access."""
    try:
        module_name = _LAZY_EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = getattr(import_module(module_name, __name__), name)
    globals()[name] = value          # cache: later lookups bypass __getattr__
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
