"""Aliases to the existing ML live recording stack (do not duplicate logic)."""

def run_api_live_scraper(match_id: str, **kwargs):
    """Chrome-free live runner (same as ``python -m ... live_runner``)."""
    from Database.Get_data.sportybet_api.live_runner import main as _main
    import sys

    argv = ["live_runner", str(match_id)]
    for k, v in kwargs.items():
        if v is True:
            argv.append(f"--{k.replace('_', '-')}")
        elif v is not False and v is not None:
            argv.extend([f"--{k.replace('_', '-')}", str(v)])
    old = sys.argv
    try:
        sys.argv = argv
        return _main()
    finally:
        sys.argv = old


def run_pipeline(*args, **kwargs):
    from run_full_pipeline import main

    return main(*args, **kwargs)