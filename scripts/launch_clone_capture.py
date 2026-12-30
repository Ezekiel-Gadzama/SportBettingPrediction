"""Launch headed Chrome (cloned profile) and capture WS frames while the user navigates."""
from __future__ import annotations

import json
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

CLONE = r"C:\Users\Ezekiel\PycharmProjects\SportBettingPrediction\.chrome_clone"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

opts = Options()
opts.add_argument(f"--user-data-dir={CLONE}")
opts.add_argument("--no-sandbox")
opts.add_argument("--window-size=1280,900")
opts.add_argument(f"--user-agent={UA}")
opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})

driver = webdriver.Chrome(options=opts)
try:
    driver.get("https://melbet.ng/")
    print("Chrome launched. Navigate to a live match and pass any Cloudflare challenge.")
    print("Capturing for 180s ...")
    time.sleep(180)
    logs = driver.get_log("performance")
except Exception as e:
    print("FAIL", str(e)[:120])
    driver.quit()
    raise

ws = set()
frames = []
for entry in logs:
    try:
        m = json.loads(entry["message"])["message"]
    except Exception:
        continue
    method = m.get("method")
    if method == "Network.webSocketCreated":
        ws.add(m["params"]["url"])
    elif method in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        d = "S" if "Sent" in method else "R"
        p = m.get("params", {}).get("response", {}).get("payloadData", "")
        frames.append((d, p[:160].encode("ascii", "replace").decode("ascii")))

print(f"\nWS hosts: {sorted(set(urlsplit(u).netloc for u in ws)) or 'NONE'}")
for u in sorted(ws):
    print("  ", u)
print(f"\nFrames ({len(frames)}):")
for d, p in frames[:30]:
    print(f"  {d}: {p}")
driver.quit()
