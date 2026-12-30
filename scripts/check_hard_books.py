import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

targets = {
    "betgr8": "https://www.betgr8.com/",
    "surebet247": "https://surebet247.com/",
    "bcgame": "https://bc.game/sports",
    "bet365": "https://www.bet365.com/",
    "winline": "https://winline.ru/",
    "ginjabet": "https://ginjabet.com/",
    "mojabet": "https://mojabet.ng/",
    "n1bet": "https://n1bet.ng/",
    "blaze": "https://blaze.com/",
    "streetbet": "https://streetbet.com/",
    "betfair": "https://www.betfair.com/",
    "livescorebet": "https://www.livescorebet.com/ng/",
}
for name, url in targets.items():
    try:
        r = creq.get(url, impersonate="chrome", timeout=15)
        print(f"{name:14s} {r.status_code}")
    except Exception as e:
        print(f"{name:14s} FAIL {str(e)[:50]}")
