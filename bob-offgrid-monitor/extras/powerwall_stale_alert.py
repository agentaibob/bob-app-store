#!/usr/bin/env python3
"""Alert, gdy inwerter lub BMS PowerWall milczy >= 10 min (i gdy dane wrócą).
Cron no_agent: pusty stdout = brak wiadomości. Czas polski."""
import json
import os
import time
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

URL = "http://UMBREL_IP:8790/api/state"
STATE = "/opt/data/offgrid/stale_alert.json"
LIMIT = 600


def hm(ts):
    return datetime.fromtimestamp(ts, ZoneInfo("Europe/Warsaw")).strftime("%d.%m %H:%M")


try:
    with open(STATE, encoding="utf-8") as f:
        st = json.load(f)
except Exception:
    st = {}
now = time.time()
down, msgs = st.get("down", {}), []

try:
    with urllib.request.urlopen(URL, timeout=20) as r:
        src = json.load(r)["sources"]
except Exception:
    src = None

if src is None:
    st.setdefault("app_since", now)
    if now - st["app_since"] >= LIMIT and "app" not in down:
        down["app"] = "Aplikacja PowerWall"
        msgs.append("⚠️ PowerWall: aplikacja nie odpowiada od %s" % hm(st["app_since"]))
else:
    st.pop("app_since", None)
    if down.pop("app", None):
        msgs.append("✅ PowerWall: aplikacja znów odpowiada (%s)" % hm(now))
    for key in ("inverter", "bms"):
        s = src.get(key)
        if not s:
            continue
        if not s["ok"] and s["age"] >= LIMIT and key not in down:
            down[key] = s["name"]
            msgs.append("⚠️ PowerWall: %s — brak danych od %s" % (s["name"], hm(now - s["age"])))
        elif s["ok"] and s["last_ts"] and key in down:
            msgs.append("✅ PowerWall: %s — dane wróciły (%s)" % (down.pop(key), hm(now)))

st["down"] = down
os.makedirs(os.path.dirname(STATE), exist_ok=True)
with open(STATE, "w", encoding="utf-8") as f:
    json.dump(st, f)
if msgs:
    print("\n".join(msgs))
