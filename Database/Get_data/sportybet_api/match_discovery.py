"""Shared external match discovery for pipeline gate and runners."""
from __future__ import annotations

from Database.Get_data.sportybet_api import flashscore_api, livescore_api, msport_api, mozzart_api
from Database.Get_data.sportybet_api import source_breaker as sb


def lookup_flashscore_livescore(home: str, away: str, start_ts) -> dict:
    """Return {flashscore, livescore, fs_down, ls_down}."""
    fs = ls = None
    fs_down = sb.blocked(sb.FLASHSCORE)
    ls_down = sb.blocked(sb.LIVESCORE)
    if not fs_down:
        try:
            fs = flashscore_api.find_match(home, away, start_ts)
        except Exception:
            fs_down = True
    try:
        ls = sb.call(sb.LIVESCORE, livescore_api.find_match, home, away, start_ts)
    except sb.CoolingDown:
        ls_down = True
    except Exception:
        ls_down = True
    return {"flashscore": fs, "livescore": ls, "fs_down": fs_down, "ls_down": ls_down}


def has_msport_live(match_id: str) -> bool | None:
    """True / False, or None when MSport list could not be read."""
    if sb.blocked("msport"):
        return None
    try:
        return sb.call("msport", msport_api.has_sr_match, str(match_id))
    except sb.CoolingDown:
        return None
    except Exception:
        return None


def has_mozzart_live(match_id: str) -> bool | None:
    if sb.blocked("mozzart"):
        return None
    try:
        return sb.call("mozzart", mozzart_api.has_betradar_match, str(match_id))
    except sb.CoolingDown:
        return None
    except Exception:
        return None


def recording_eligible(match_id: str, home: str, away: str, start_ts) -> tuple[bool, str]:
    """Accept when ANY of FlashScore, LiveScore, MSport, Mozzart has the match."""
    ext = lookup_flashscore_livescore(home, away, start_ts)
    fs, ls = ext["flashscore"], ext["livescore"]
    ms = has_msport_live(match_id)
    mz = has_mozzart_live(match_id)
    found = []
    if fs:
        found.append(f"FlashScore {fs['id']}")
    if ls:
        found.append(f"LiveScore {ls['id']}")
    if ms:
        found.append("MSport live list")
    if mz:
        found.append("Mozzart live")
    if found:
        return True, ", ".join(found)
    down = []
    if ext["fs_down"]:
        down.append("FlashScore")
    if ext["ls_down"]:
        down.append("LiveScore")
    if ms is None:
        down.append("MSport")
    if mz is None:
        down.append("Mozzart")
    if down and not (fs or ls) and ms is not True and mz is not True:
        return False, f"not found; unavailable: {', '.join(down)} (retry)"
    return False, "not on FlashScore, LiveScore, MSport, or Mozzart"