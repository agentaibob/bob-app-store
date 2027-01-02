#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PowerWall — podglad awaryjnego zestawu off-grid.

Zbiera dane z:
  * licznika Tuya "PowerWall" (V, A, W, kWh)
  * gniazdek Tuya "UPS" i "+PWR" (stan)
  * BMS JK (opcjonalnie, pozniej)
i serwuje webowy dashboard (mobile-first) + API.

Tryb demo: gdy brak dzialajacych danych Tuya, symuluje dzien wg parametrow
z config.json (400 W, G12W, 4S 280 Ah, 32V/10A PSU, PV NW).
"""
import csv
import io
import json
import math
import os
import random
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone, timedelta, date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

try:
    from zoneinfo import ZoneInfo
    WARSAW = ZoneInfo("Europe/Warsaw")
except Exception:  # pragma: no cover
    WARSAW = timezone(timedelta(hours=1))

DATA_DIR = os.environ.get("OFFGRID_DATA", os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(DATA_DIR, "history.db")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
PORT = int(os.environ.get("OFFGRID_PORT", "8790"))
CET = timezone(timedelta(hours=1))
VERSION = "0.1.13"

LOCK = threading.RLock()
CFG = {}
STATE = {
    "ts": 0, "v": 0.0, "a": 0.0, "w": 0.0, "soc": 0.0, "mode": "bypass",
    "tariff": "offpeak", "ups": False, "pwr": False, "pv": 0.0, "load": 0.0,
    "grid": 0.0, "source": "demo", "err": "", "kwh": 0.0, "auto": True,
    "control_enabled": False,
    "inverter": {},
}


# --------------------------------------------------------------------------
# konfiguracja
# --------------------------------------------------------------------------
def load_cfg():
    global CFG
    with LOCK:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            CFG = json.load(f)
        return CFG


CFG_MTIME = 0.0


def maybe_reload_cfg():
    global CFG_MTIME
    try:
        m = os.path.getmtime(CONFIG_PATH)
        if m != CFG_MTIME:
            load_cfg()
            CFG_MTIME = m
    except Exception:
        pass


def env_path():
    """Sciezka do pliku z danymi Tuya (dziala w kontenerze i lokalnie)."""
    p = CFG.get("tuya", {}).get("env", "tuya.env") or "tuya.env"
    if os.path.exists(p):
        return p
    alt = os.path.join(DATA_DIR, os.path.basename(p))
    return alt if os.path.exists(alt) else ""


# --------------------------------------------------------------------------
# kalendarz / taryfa G12W
# --------------------------------------------------------------------------
def _easter(y):
    a = y % 19
    b = y // 100
    c = y % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(y, month, day)


def _holidays(y):
    e = _easter(y)
    return {
        date(y, 1, 1), date(y, 1, 6), e, e + timedelta(days=1), date(y, 5, 1),
        date(y, 5, 3), e + timedelta(days=49), e + timedelta(days=60),
        date(y, 8, 15), date(y, 11, 1), date(y, 11, 11),
        date(y, 12, 25), date(y, 12, 26),
    }


def is_offday_cet(d):
    return d.weekday() >= 5 or d in _holidays(d.year)


def tariff_at(dt_utc):
    """G12W wg zegara licznika (czas zimowy = UTC+1, bez DST)."""
    d = dt_utc.astimezone(CET)
    if is_offday_cet(d.date()):
        return "offpeak"
    minute = d.hour * 60 + d.minute
    if 360 <= minute < 780 or 900 <= minute < 1320:
        return "peak"
    return "offpeak"


def next_tariff_change(dt_utc):
    t0 = tariff_at(dt_utc)
    for k in range(1, 24 * 60 + 1):
        t = dt_utc + timedelta(minutes=k)
        if tariff_at(t) != t0:
            return t
    return dt_utc + timedelta(hours=1)


def tariff_price(tariff):
    t = CFG.get("tariff", {})
    return float(t.get("peak_price", 1.17)) if tariff == "peak" else float(t.get("offpeak_price", 0.57))


# --------------------------------------------------------------------------
# PV — plon balkonu NW, miesieczne kWh/kWp z Open-Meteo 2025 x PR 0.8
# --------------------------------------------------------------------------
def pv_power(local_dt):
    s = CFG.get("solar", {})
    kwp = float(s.get("kwp", 0.8))
    monthly = s.get("monthly_kwh_per_kwp") or [8, 15, 29, 44, 57, 67, 59, 53, 33, 18, 9, 7]
    dim = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][local_dt.month - 1]
    daily_kwh = monthly[local_dt.month - 1] / dim * kwp
    h = local_dt.hour + local_dt.minute / 60.0
    if h < 7 or h > 21:
        return 0.0
    # NW: szczyt popoludniowo-wieczorny, zima tylko rozproszone
    w = 0.25 + 0.75 * math.exp(-((h - 16.0) ** 2) / 22.0)
    # normalizacja: suma wag po godzinach ~ 1 (godziny 7..21)
    norm = sum(0.25 + 0.75 * math.exp(-((hh - 16.0) ** 2) / 22.0) for hh in range(7, 22))
    return daily_kwh * 1000.0 * w / norm


# --------------------------------------------------------------------------
# baza
# --------------------------------------------------------------------------
def db():
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.execute(
        "CREATE TABLE IF NOT EXISTS samples ("
        "ts INTEGER PRIMARY KEY, v REAL, a REAL, p REAL, soc REAL, tariff TEXT, "
        "mode TEXT, ups INTEGER, pwr INTEGER, pv REAL, load REAL, grid REAL, src TEXT)"
    )
    con.commit()
    return con


def insert_sample(ts, v, a, p, soc, tariff, mode, ups, pwr, pv, load, grid, src):
    with LOCK:
        con = db()
        con.execute(
            "INSERT OR REPLACE INTO samples VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (int(ts), v, a, p, soc, tariff, mode, int(bool(ups)), int(bool(pwr)), pv, load, grid, src),
        )
        con.commit()
        con.close()


# --------------------------------------------------------------------------
# symulator (demo)
# --------------------------------------------------------------------------
class Sim:
    def __init__(self):
        self.t = None
        self.soc = 100.0
        self.ups = True
        self.pwr = False
        self.mode = "bypass"
        self.v = 13.4
        self.a = 0.0
        self.p = 0.0

    def reset(self, now):
        local0 = now.astimezone(WARSAW).replace(hour=0, minute=0, second=0, microsecond=0)
        self.t = local0.astimezone(timezone.utc)
        self.soc = 100.0
        self.ups = True
        self.pwr = False

    def step_to(self, now, store_backfill=False):
        if self.t is None or now < self.t or now.astimezone(WARSAW).date() != self.t.astimezone(WARSAW).date():
            self.reset(now)
        while self.t < now:
            dt = min(60.0, (now - self.t).total_seconds())
            if dt <= 0:
                break
            self.t = self.t + timedelta(seconds=dt)
            self._step(dt)
            if store_backfill and int(self.t.timestamp()) % 300 < 60:
                insert_sample(int(self.t.timestamp()), self.v, self.a, self.p, self.soc,
                              tariff_at(self.t), self.mode, self.ups, self.pwr,
                              self._pv, self._load, self._grid, "demo")

    def _step(self, dt):
        b = CFG.get("battery", {})
        cap = float(b.get("capacity_ah", 280))
        smin = float(b.get("usable_soc_min", 12))
        smax = float(b.get("usable_soc_max", 96))
        beta = float(b.get("eff_inverter", 0.91))
        idle = float(b.get("idle_w_inverter", 25))
        tariff = tariff_at(self.t)
        local = self.t.astimezone(WARSAW)

        load = float(CFG.get("load", {}).get("default_w", 400)) * (1 + random.uniform(-0.008, 0.008))
        pv = pv_power(local)
        auto = CFG.get("auto", True)
        if auto:
            if tariff == "peak":
                if self.soc <= smin:
                    self.ups, self.pwr = True, False
                else:
                    self.ups, self.pwr = False, False
            else:
                self.ups = True
                self.pwr = self.soc < smax - 1
        v0 = 12.25 + 1.30 * self.soc / 100.0
        taper = 1.0 if self.soc < 90 else max(0.0, (smax - self.soc) / 6.0)
        if self.ups:
            gc = float(b.get("charge_amps_grid", 20)) * 13.8 * taper if self.soc < smax else 0.0
            psu = float(b.get("psu_w", 320)) * 0.92 if (self.pwr and self.soc < smax) else 0.0
            i = (gc + psu + pv * 0.95) / v0
            grid = load + idle * 0.3 + (gc / 0.9 if gc > 0 else 0.0) + (float(b.get("psu_w", 320)) if self.pwr else 0.0)
            mode = "charge" if i > 0.5 else "bypass"
        else:
            need = load / beta + idle
            i = -(need - pv * 0.95) / v0
            grid = 0.0
            mode = "island"
        if self.soc >= 100.0 and i > 0:
            i = 0.0
        v = min(14.6, max(10.5, v0 + 0.004 * i))
        soc = self.soc + i * dt / 3600.0 / cap * 100.0
        if soc >= 100.0:
            soc, i = 100.0, min(i, 0.0) if i < 0 else 0.0
        if soc <= 0.0:
            soc, i = 0.0, max(i, 0.0)
        self.soc, self.v, self.a, self.p = soc, v, i, v * i
        self._pv, self._load, self._grid = pv, load, grid
        self.mode = mode


# --------------------------------------------------------------------------
# Tuya (live)
# --------------------------------------------------------------------------
class TuyaSource:
    """Live: licznik PowerWall + gniazdka VOLT (UPS=dp2) i +PWR (dp1) po LAN."""

    # OCV pakietu 4S LiFePO4 [V] -> SOC [%] (kalibrowane wskazaniami BMS JK)
    OCV = [(11.80, 0.0), (12.40, 5.0), (12.76, 10.0), (12.84, 20.0), (12.92, 30.0),
           (13.00, 40.0), (13.08, 50.0), (13.12, 60.0), (13.20, 70.0), (13.28, 80.0),
           (13.40, 90.0), (13.60, 100.0)]
    R_IR = 0.0055  # om: spadek licznik->OCV przy obciazeniu (kalibracja z BMS)

    def __init__(self):
        self.dev = {}
        self.last_refresh = 0.0
        self.retry_at = {}
        self.good = {}
        self.raw = {}
        self.last_ts = None
        self.ah = float(CFG.get("battery", {}).get("capacity_ah", 280))
        self.soc = None
        self.load_est = 0.0
        self.soc_path = os.path.join(DATA_DIR, "soc.json")
        try:
            with open(self.soc_path, encoding="utf-8") as f:
                d = json.load(f)
            if time.time() - float(d.get("ts", 0)) < 12 * 3600:
                self.soc = float(d.get("soc"))
        except Exception:
            pass

    def _save_soc(self):
        try:
            tmp = self.soc_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"soc": round(self.soc, 2), "ts": time.time()}, f)
            os.replace(tmp, self.soc_path)
        except Exception:
            pass

    def _env(self):
        d = {}
        path = env_path()
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                d[k.strip()] = v.strip()
        return d

    def _refresh(self):
        import tinytuya
        if self.dev and time.time() - self.last_refresh < 1800:
            return
        if self.dev:
            self.last_refresh = time.time()   # przy błędzie chmury zostają stare klucze
        e = self._env()
        c = tinytuya.Cloud(apiRegion=e.get("TUYA_REGION", "eu"),
                           apiKey=e.get("TUYA_ACCESS_ID"), apiSecret=e.get("TUYA_ACCESS_SECRET"),
                           configFile=os.path.join(DATA_DIR, ".tinytuya.json"))
        devs = c.getdevices()
        byname = {d.get("name"): d for d in devs} if isinstance(devs, list) else {}
        out = {}
        for role, dc in CFG.get("tuya", {}).get("devices", {}).items():
            d = byname.get(dc.get("name"))
            key = (d.get("local_key") or d.get("key")) if d else None
            if d and key:
                out[role] = {"id": d["id"], "key": key, "ip": dc.get("ip")}
        if not out:
            raise RuntimeError("brak urzadzen w chmurze Tuya")
        self.dev = out
        self.last_refresh = time.time()

    def _dps(self, role):
        import tinytuya
        d = self.dev[role]
        last = None
        known = d.get("ver")
        for ver in ([known] if known else []) + [x for x in (3.4, 3.5, 3.3) if x != known]:
            try:
                # krótkie limity: nieodpowiadające urządzenie nie może blokować pętli
                dev = tinytuya.Device(d["id"], d["ip"], d["key"], connection_timeout=3,
                                      connection_retry_limit=1, connection_retry_delay=0)
                dev.set_version(ver)
                dev.set_socketTimeout(3)
                r = dev.status()
                if isinstance(r, dict) and "dps" in r:
                    d["ver"] = ver
                    if role != "meter":     # bez tego SP-03 oddaje zapamiętaną moc
                        dev.updatedps([18, 19, 20])
                        time.sleep(1.0)
                        r2 = dev.status()
                        if isinstance(r2, dict) and "dps" in r2:
                            r["dps"].update(r2["dps"])
                    return r["dps"]
            except Exception as exc:
                last = exc
        raise RuntimeError("%s (%s) nie odpowiada lokalnie: %r" % (role, d.get("ip"), last))

    def set_switch(self, channel, on):
        import tinytuya
        chans = CFG["tuya"]["channels"]
        cc = chans[channel]
        dps = [str(cc["dp"])]
        if channel == "pwr" and "pwr2" in chans:     # K1 i K2 zawsze razem
            dps.append(str(chans["pwr2"]["dp"]))
        d = self.dev[cc.get("device", "volt")]
        dev = tinytuya.Device(d["id"], d["ip"], d["key"])
        dev.set_version(d.get("ver") or 3.3)
        dev.set_socketTimeout(3)
        for dp in dps:
            dev.set_value(int(dp), bool(on))
        time.sleep(1.0)
        r = dev.status()
        got = r.get("dps", {}) if isinstance(r, dict) else {}
        if not all(dp in got and bool(got[dp]) == bool(on) for dp in dps):
            raise RuntimeError("gniazdko nie potwierdziło stanu")

    @classmethod
    def _soc_from_ocv(cls, v):
        if v <= cls.OCV[0][0]:
            return 0.0
        for (v0, s0), (v1, s1) in zip(cls.OCV, cls.OCV[1:]):
            if v <= v1:
                return s0 + (s1 - s0) * (v - v0) / (v1 - v0)
        return 100.0

    def poll(self):
        self._refresh()
        mm = CFG.get("tuya", {}).get("meter_map", {})

        def mv(dps, key):
            mp = mm.get(key)
            if not mp:
                return 0.0
            return float(dps.get(str(mp[0]), 0) or 0) * float(mp[1])

        bms = bms_fresh()
        inv = inv_fresh()
        errs = []
        dps_by_dev = {}

        def read(role):
            if role not in dps_by_dev:
                try:
                    # po błędzie urządzenie odpoczywa 60 s
                    if time.time() < self.retry_at.get(role, 0):
                        raise RuntimeError("przerwa po błędzie")
                    dps_by_dev[role] = self._dps(role)
                    self.good[role] = (time.time(), dps_by_dev[role])
                except Exception as exc:
                    if time.time() >= self.retry_at.get(role, 0):
                        self.retry_at[role] = time.time() + 60
                        print("tuya %s: %r" % (role, exc), flush=True)
                    # gniazdka: chwilowy zanik Wi-Fi -> ostatni odczyt (max 90 s)
                    ts, last = self.good.get(role, (0, None))
                    if role != "meter" and time.time() - ts < 90:
                        dps_by_dev[role] = last
                        return last
                    dps_by_dev[role] = None
                    errs.append("licznik nie odpowiada" if role == "meter" else "gniazdko %s nie odpowiada" % CFG["tuya"]["devices"][role]["name"])
            return dps_by_dev[role]

        # bateria: BMS -> licznik Tuya (tylko gdy BMS milczy) -> inwerter
        v = a = w = 0.0
        bat_src = ""
        if bms:
            v, a, bat_src = float(bms["pack_v"]), float(bms["current"]), "BMS"
            w = v * a
        else:
            errs.append("BMS milczy")
            mdps = read("meter")
            if mdps:
                v, a, w, bat_src = mv(mdps, "v"), mv(mdps, "a"), mv(mdps, "w"), "licznik"
                if abs(w) < 1 and abs(a) > 0.5 and v > 0:
                    w = v * a
            elif inv:       # w inwerterze dodatnie = rozładowanie
                v, bat_src = float(inv.get("batt_v") or 0), "inwerter"
                w = -float(inv.get("batt_power") or 0)
                a = w / v if v else 0.0
        if not bat_src and not inv:
            raise RuntimeError("brak danych: BMS, licznik i inwerter milcza")

        plug_ok = True
        ups = pwr = pwr2 = False
        for ch, cc in CFG.get("tuya", {}).get("channels", {}).items():
            dps = read(cc.get("device", "volt"))
            if dps is None:
                plug_ok = False
                continue
            state = bool(dps.get(str(cc.get("dp")), False))
            if ch == "ups":
                ups = state
            elif ch == "pwr":
                pwr = state
            elif ch == "pwr2":          # drugi kanał gniazdka +PWR: tylko podgląd
                pwr2 = state
        if not inv:
            errs.append("inwerter milczy")
        elif not plug_ok:
            ups = float(inv.get("grid_v") or 0) > 100
        self.raw = dps_by_dev
        # każdy kanał ma własne gniazdko = osobny pomiar mocy, napięcia i prądu
        meas = {}
        for ch, on in (("ups", ups), ("pwr", pwr or pwr2)):   # gniazdko mierzy sumę kanałów
            cc = CFG["tuya"]["channels"][ch]
            x = dps_by_dev.get(cc.get("device", "volt")) or {}
            meas[ch] = (float(x.get("19", 0) or 0) * 0.1 if on else 0.0,
                        float(x.get("20", 0) or 0) * 0.1,
                        float(x.get("18", 0) or 0) / 1000.0 if on else 0.0)
        ups_w, pwr_w = meas["ups"][0], meas["pwr"][0]
        grid_w = ups_w + pwr_w
        grid_v = meas["ups"][1] or meas["pwr"][1]

        now = time.time()
        dt = (now - self.last_ts) if self.last_ts else 0.0
        soc_v = self._soc_from_ocv(v - a * self.R_IR) if v else (self.soc or 0.0)
        if self.soc is None:
            self.soc = soc_v
        elif a <= -2.0:
            # rozladowanie: ciagnij powoli do krzywej OCV (z kompensacja IR)
            if abs(soc_v - self.soc) > 15:
                self.soc = soc_v
            else:
                self.soc += (soc_v - self.soc) * 0.35
        elif a >= 2.0:
            if 0 < dt < 180:
                self.soc += a * dt / 3600.0 / self.ah * 100.0
        else:
            self.soc = soc_v
        self.last_ts = now
        if v >= 13.70 and abs(a) < 3.0:
            self.soc = 100.0
        if bms:                     # SOC z BMS ma pierwszeństwo przed szacunkiem
            self.soc = float(bms["soc"])
        self.soc = max(0.0, min(100.0, self.soc))
        self._save_soc()

        # tryb: decyduje inwerter (czy widzi 230 V), gniazdko tylko gdy inwerter milczy
        if inv:
            island = float(inv.get("grid_v") or 0) < 100 or inv.get("work_state") == 2
        else:
            island = not ups
        mode = "island" if island else ("charge" if w > 5 else "bypass")
        # pobór domu: pomiar inwertera; w wyspie awaryjnie z licznika baterii
        load, load_src = None, ""     # None = brak danych (nie zero)
        if inv and abs(inv.get("p_load") or 0) > 0:
            load, load_src = float(abs(inv["p_load"])), "inwerter"
        elif mode == "island" and w < -5:
            load, load_src = abs(w) * 0.91, "licznik"
        elif inv:
            load, load_src = 0.0, "inwerter"
        # panele i zasilacz mają wspólne wejście MPPT: PV da się zmierzyć tylko bez +PWR
        mppt = float((inv or {}).get("charger", {}).get("watt", 0) or 0)
        pv = mppt if (inv and not pwr and pwr_w <= 5) else None
        if not plug_ok:
            grid_w = None
        grid_a = meas["ups"][2] + meas["pwr"][2]
        return {"v": v, "a": a, "w": w, "soc": self.soc, "ups": ups, "pwr": pwr, "pwr2": pwr2,
                "kwh": 0.0, "pv": pv, "load": load, "load_src": load_src, "grid": grid_w,
                "bat_src": bat_src, "grid_a": grid_a, "grid_v": grid_v, "pwr_w": pwr_w, "ups_w": ups_w, "mode": mode,
                "plug_ok": plug_ok, "warn": " · ".join(errs)}


# --------------------------------------------------------------------------
# automat z BMS (uzupełnia harmonogramy Tuya)
#   pn-pt 06-13 i 15-22: SOC <= 15% lub pakiet <= 12,40 V  -> UPS ON
#   BMS milczy >= 10 min w tych godzinach                  -> UPS ON (bezpiecznie)
#   zawsze: SOC >= 100%                                    -> +PWR OFF
# --------------------------------------------------------------------------
class BmsRules:
    NEED = 3            # tyle kolejnych ramek BMS musi spełnić warunek

    def __init__(self):
        self.low = self.full = 0
        self.frame = 0.0
        self.seen = time.time()
        self.last = ""

    @staticmethod
    def in_window(local):
        m = local.hour * 60 + local.minute
        return local.weekday() < 5 and (360 <= m < 780 or 900 <= m < 1320)

    def decide(self, cfg, bms, ups, pwr, local, now):
        """Zwraca listę (kanał, stan, powód)."""
        r = cfg.get("bms_rules", {})
        window = self.in_window(local)
        if not bms:
            self.low = self.full = 0
            if window and not ups and now - self.seen >= float(r.get("stale_min", 10)) * 60:
                return [("ups", True, "BMS milczy od %d min" % ((now - self.seen) // 60))]
            return []
        self.seen = now
        if bms.get("rx_ts") != self.frame:
            self.frame = bms.get("rx_ts")
            soc, v = float(bms["soc"]), float(bms["pack_v"])
            low = soc <= float(r.get("ups_on_soc", 15)) or v <= float(r.get("ups_on_v", 12.40))
            self.low = self.low + 1 if low else 0
            self.full = self.full + 1 if soc >= float(r.get("pwr_off_soc", 100)) else 0
        out = []
        if window and not ups and self.low >= self.NEED:
            out.append(("ups", True, "BMS %s%% · %.2f V" % (bms["soc"], float(bms["pack_v"]))))
        if pwr and self.full >= self.NEED:
            out.append(("pwr", False, "bateria pełna %s%%" % bms["soc"]))
        return out

    def run(self, data):
        cfg = CFG
        if not (cfg.get("auto", True) and cfg.get("bms_rules", {}).get("enabled")):
            return
        if not data.get("plug_ok"):
            return
        local = datetime.now(timezone.utc).astimezone(WARSAW)
        for ch, on, why in self.decide(cfg, bms_fresh(), data["ups"], data["pwr"] or data.get("pwr2"), local, time.time()):
            name = "UPS" if ch == "ups" else "+PWR"
            try:
                TUYA.set_switch(ch, on)
                res = "%s %s (%s)" % (name, "ON" if on else "OFF", why)
            except Exception as exc:
                res = "BŁĄD przełączenia %s: %s" % (name, str(exc)[:100])
            self.last = local.strftime("%d.%m %H:%M ") + res
            print("automat BMS: " + self.last, flush=True)
            try:
                with open(os.path.join(DATA_DIR, "rules.log"), "a", encoding="utf-8") as f:
                    f.write(self.last + "\n")
            except Exception:
                pass


RULES = BmsRules()


# --------------------------------------------------------------------------
# zbieracz
# --------------------------------------------------------------------------
SIM = Sim()
TUYA = None
INV = {}
BMS = {}
BMS_PATH = os.path.join(DATA_DIR, "bms.json")
BMS_MAX_AGE = 240
INV_MAX_AGE = 60


def inv_fresh():
    with LOCK:
        d = dict(INV)
    return d if d and time.time() - d.get("rx_ts", 0) < INV_MAX_AGE else None


def bms_fresh():
    with LOCK:
        d = dict(BMS)
    return d if d and time.time() - d.get("rx_ts", 0) < BMS_MAX_AGE else None
LAST_SAMPLE = 0.0
START = time.time()
PLUG_MAX_AGE = 120


def source_status():
    """Świeżość każdego źródła; przed pierwszym odczytem wiek liczony od startu."""
    now = time.time()
    with LOCK:
        items = [("inverter", "Inwerter (USB)", INV.get("rx_ts", 0), INV_MAX_AGE),
                 ("bms", "BMS (Bluetooth)", BMS.get("rx_ts", 0), BMS_MAX_AGE)]
    if TUYA is not None:
        for role in ("volt", "pwr"):
            name = CFG.get("tuya", {}).get("devices", {}).get(role, {}).get("name", role)
            items.append((role, "Gniazdko " + name, TUYA.good.get(role, (0, None))[0], PLUG_MAX_AGE))
    out = {}
    for key, name, ts, max_age in items:
        age = now - (ts or START)
        out[key] = {"name": name, "ok": age < max_age, "last_ts": int(ts) if ts else None, "age": int(age)}
    return out


def r1(x):
    return None if x is None else round(x, 1)


def collector():
    global TUYA, LAST_SAMPLE
    while True:
        try:
            maybe_reload_cfg()
            with LOCK:
                cfg = CFG
            now_utc = datetime.now(timezone.utc)
            tariff = tariff_at(now_utc)
            auto = bool(cfg.get("auto", True))
            ctl = bool(cfg.get("control_enabled", False))
            src = "demo"
            err = ""
            data = None
            live_tried = False
            if env_path():
                live_tried = True
                try:
                    if TUYA is None:
                        TUYA = TuyaSource()
                    data = TUYA.poll()
                    src = "tuya"
                    RULES.run(data)
                except Exception as exc:
                    err = "%s: %s" % (type(exc).__name__, str(exc)[:200])
                    data = None
            if data is None and live_tried:
                with LOCK:
                    STATE["err"] = err
                    STATE["source"] = "tuya"
                    STATE["ts"] = int(now_utc.timestamp())
                time.sleep(float(CFG.get("poll_interval", 5)))
                continue
            if data is None:
                if SIM.t is None or not math.isfinite(SIM.soc):
                    SIM.reset(now_utc)
                SIM.step_to(now_utc, store_backfill=(LAST_SAMPLE == 0.0))
                data = {"v": SIM.v, "a": SIM.a, "w": SIM.p, "soc": SIM.soc, "ups": SIM.ups,
                        "pwr": SIM.pwr, "kwh": 0.0, "pv": SIM._pv, "load": SIM._load,
                        "grid": SIM._grid, "mode": SIM.mode}
            else:
                data.setdefault("mode", "live")
                err = data.get("warn", "")
            with LOCK:
                STATE.update({
                    "ts": int(now_utc.timestamp()), "v": round(data["v"], 2), "a": round(data["a"], 2),
                    "w": round(data["w"], 1), "soc": round(data["soc"], 1), "mode": data.get("mode", "live"),
                    "tariff": tariff, "ups": bool(data.get("ups")), "pwr": bool(data.get("pwr")), "pwr2": bool(data.get("pwr2")),
                    "pv": r1(data.get("pv", 0.0)), "load": r1(data.get("load", 0.0)),
                    "grid": r1(data.get("grid", 0.0)), "grid_v": round(data.get("grid_v", 0.0), 1),
                    "pwr_w": round(data.get("pwr_w", 0.0), 1), "ups_w": round(data.get("ups_w", 0.0), 1),
                    "kwh": data.get("kwh", 0.0),
                    "load_src": data.get("load_src", ""), "bat_src": data.get("bat_src", ""), "grid_a": round(data.get("grid_a", 0.0), 2),
                    "source": src, "err": err, "plug_ok": data.get("plug_ok", True), "data_ts": int(now_utc.timestamp()), "auto": auto, "control_enabled": ctl,
                })
            ts = int(now_utc.timestamp())
            if ts - LAST_SAMPLE >= int(cfg.get("history_interval", 30)):
                insert_sample(ts, data["v"], data["a"], data["w"], data["soc"], tariff,
                              data.get("mode", "live"), data.get("ups"), data.get("pwr"),
                              data.get("pv", 0.0), data.get("load", 0.0), data.get("grid", 0.0), src)
                LAST_SAMPLE = ts
        except Exception as exc:  # pragma: no cover
            with LOCK:
                STATE["err"] = "collector: %s" % str(exc)[:200]
        time.sleep(float(CFG.get("poll_interval", 5)))


# --------------------------------------------------------------------------
# API
# --------------------------------------------------------------------------
def day_stats():
    now_local = datetime.now(timezone.utc).astimezone(WARSAW)
    start = now_local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    con = db()
    rows = con.execute(
        "SELECT ts,p,pv,load,grid,tariff FROM samples WHERE ts>=? ORDER BY ts", (int(start.timestamp()),)
    ).fetchall()
    con.close()
    ch = dis = pvk = grd = cost = 0.0
    for i, r in enumerate(rows):
        if i == 0:
            continue
        p0 = rows[i - 1]
        dt = min(300, max(0, r[0] - p0[0]))
        pm = (r[1] + p0[1]) / 2.0
        if pm > 0:
            ch += pm * dt / 3600.0
        else:
            dis += -pm * dt / 3600.0
        if r[2] is not None and p0[2] is not None:
            pvk += (r[2] + p0[2]) / 2.0 * dt / 3600.0
        if r[4] is not None and p0[4] is not None:
            g = (r[4] + p0[4]) / 2.0
            grd += g * dt / 3600.0
            cost += g * dt / 3600.0 * tariff_price(r[5]) / 1000.0
    return {"charged_kwh": round(ch / 1000, 3), "discharged_kwh": round(dis / 1000, 3),
            "pv_kwh": round(pvk / 1000, 3), "grid_kwh": round(grd / 1000, 3), "cost_zl": round(cost, 2)}


def history_rows(hours=24):
    since = int(time.time()) - hours * 3600
    con = db()
    rows = con.execute(
        "SELECT ts,soc,p,tariff,mode,pv,load,grid FROM samples WHERE ts>=? ORDER BY ts", (since,)
    ).fetchall()
    con.close()
    if len(rows) > 720:
        step = len(rows) // 720 + 1
        rows = rows[::step] + [rows[-1]]
    return [{"ts": r[0], "soc": r[1], "p": r[2], "tariff": r[3], "mode": r[4],
             "pv": r[5], "load": r[6], "grid": r[7]} for r in rows]


def build_state():
    with LOCK:
        s = dict(STATE)
        cfg = CFG
    now_utc = datetime.now(timezone.utc)
    local = now_utc.astimezone(WARSAW)
    nxt = next_tariff_change(now_utc)
    b = cfg.get("battery", {})
    cap_kwh = float(b.get("capacity_ah", 280)) * float(b.get("nominal_v", 12.8)) / 1000.0
    # taryfa: przelicz na biezaco (STATE mogl byc sprzed kilku s)
    tariff = tariff_at(now_utc)
    s["tariff"] = tariff
    s["now_local"] = local.strftime("%Y-%m-%d %H:%M:%S")
    s["now_utc"] = now_utc.strftime("%Y-%m-%d %H:%M:%S")
    s["tariff_next_ts"] = int(nxt.timestamp())
    s["tariff_next_in_min"] = int((nxt - now_utc).total_seconds() // 60)
    s["tariff_price"] = tariff_price(tariff)
    s["cap_kwh"] = cap_kwh
    s["usable_kwh"] = cap_kwh * (float(b.get("usable_soc_max", 96)) - float(b.get("usable_soc_min", 12))) / 100.0
    s["kwh_soc"] = round(cap_kwh * s["soc"] / 100.0, 2)
    # kierunek mocy baterii: + ladowanie, - rozladowanie (demo), live: znak z licznika
    s["p"] = s.get("w", 0.0)
    s["grid_v"] = s.get("grid_v", 0.0)
    s["history"] = history_rows(24)
    s["day"] = day_stats()
    s["inverter"] = inv_fresh() or {}
    bms = bms_fresh()
    s["bms"] = bms or {}
    if bms and float(bms.get("nominal_ah") or 0) > 0:     # pojemność wg BMS zamiast z konfiguracji
        cap_kwh = float(bms["nominal_ah"]) * float(b.get("nominal_v", 12.8)) / 1000.0
        s["cap_kwh"] = cap_kwh
        s["usable_kwh"] = cap_kwh * (float(b.get("usable_soc_max", 96)) - float(b.get("usable_soc_min", 12))) / 100.0
    s["soc_source"] = "bms" if bms else "szacunek"
    if bms:
        s["soc"] = float(bms["soc"])
        s["kwh_soc"] = round(float(bms.get("remaining_ah", 0)) * float(b.get("nominal_v", 12.8)) / 1000.0, 2)
    s["version"] = VERSION
    s["sources"] = source_status()
    s["bms_rules"] = bool(cfg.get("bms_rules", {}).get("enabled"))
    s["rules_last"] = RULES.last
    return s


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------
INDEX_PATH = os.path.join(DATA_DIR, "index.html")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "PowerWall/" + VERSION

    def log_message(self, fmt, *args):  # cisza w logach
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if extra:
            for k, v in extra.items():
                self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def _csv(self, rows, header):
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(header)
        w.writerows(rows)
        return self._send(200, buf.getvalue(), "text/csv; charset=utf-8")

    def _pin_ok(self):
        if not CFG.get("pin_required", False):
            return True
        pin = self.headers.get("X-Pin")
        if not pin:
            q = parse_qs(urlparse(self.path).query)
            pin = (q.get("pin") or [None])[0]
        return bool(pin) and pin == str(CFG.get("pin", ""))

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            try:
                with open(INDEX_PATH, encoding="utf-8") as f:
                    return self._send(200, f.read(), "text/html; charset=utf-8")
            except Exception as exc:
                return self._send(500, "brak index.html: %s" % exc, "text/plain; charset=utf-8")
        if path == "/api/health":
            with LOCK:
                st = dict(STATE)
            return self._send(200, json.dumps({"status": "ok", "version": VERSION, "source": st.get("source"),
                                                "ts": st.get("ts"), "err": st.get("err")}))
        if path == "/widgets/offgrid":
            with LOCK:
                st = dict(STATE)
            tariff = tariff_at(datetime.now(timezone.utc))
            items = [
                {"icon": "battery", "text": "%d%%" % round(st.get("soc", 0)), "subtext": "Bateria"},
                {"icon": "bolt", "text": "%d W" % round(abs(st.get("w", 0))), "subtext": "Ladowanie" if st.get("w", 0) > 0 else "Oddawanie"},
                {"icon": "clock", "text": "SZCZYT" if tariff == "peak" else "POZA SZCZ.", "subtext": "Taryfa G12W"},
            ]
            return self._send(200, json.dumps({"type": "three-stats", "link": "", "items": items}))
        if path.startswith("/api/"):
            if not self._pin_ok():
                return self._send(401, json.dumps({"error": "pin"}))
            if path == "/api/state":
                try:
                    return self._send(200, json.dumps(build_state(), ensure_ascii=False))
                except Exception as exc:
                    return self._send(500, json.dumps({"error": str(exc)}))
            if path == "/api/debug":
                raw = getattr(TUYA, "raw", None) if TUYA else None
                with LOCK:
                    return self._send(200, json.dumps({"state": STATE, "devices": TUYA.dev if TUYA else None,
                                                        "raw": raw}, ensure_ascii=False, default=str))
            if path == "/api/log":
                con = db()
                rows = con.execute("SELECT ts,v,a,p,soc,tariff,mode,ups,pwr,pv,load,grid,src FROM samples ORDER BY ts DESC LIMIT 50").fetchall()
                con.close()
                return self._send(200, json.dumps(rows))
            if path in ("/api/grafana/series", "/api/grafana/now"):
                # CSV dla Grafana (Infinity datasource): /api/grafana/series?seconds=21600
                q = parse_qs(urlparse(self.path).query)
                if path.endswith("/now"):
                    st = build_state()
                    hdr = ["time", "v", "a", "w", "soc", "pv", "load", "grid",
                           "grid_v", "mode", "tariff", "ups", "pwr"]
                    row = [datetime.fromtimestamp(int(st.get("ts", time.time())), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                           st.get("v", 0), st.get("a", 0), st.get("w", 0), st.get("soc", 0),
                           st.get("pv", 0), st.get("load", 0), st.get("grid", 0),
                           st.get("grid_v", 0), st.get("mode", ""), st.get("tariff", ""),
                           int(bool(st.get("ups"))), int(bool(st.get("pwr")))]
                    return self._csv([row], hdr)
                try:
                    seconds = float((q.get("seconds") or [None])[0] or 0)
                except Exception:
                    seconds = 0.0
                frm = (q.get("from") or [None])[0]
                to = (q.get("to") or [None])[0]
                if frm and to:
                    try:
                        t_from = int(float(frm)); t_to = int(float(to))
                        # frontend potrafi podać ms (1e12) albo sekundy/1000 (1.8e6) — normalizuj do sekund
                        for _nm in range(3):
                            if t_from > 100000000000:
                                t_from //= 1000
                            if t_to > 100000000000:
                                t_to //= 1000
                            if 0 < t_from < 1000000000:
                                t_from *= 1000
                            if t_to < 1000000000:
                                t_to *= 1000
                    except Exception:
                        t_from = t_to = 0
                else:
                    t_to = int(time.time())
                    t_from = 0
                if t_from <= 0 or t_to <= t_from:
                    if seconds <= 0:
                        try:
                            seconds = float((q.get("minutes") or ["180"])[0]) * 60.0
                        except Exception:
                            seconds = 10800.0
                    seconds = max(300.0, min(seconds, 7 * 86400.0))
                    t_to = int(time.time())
                    t_from = t_to - int(seconds)
                t_to = min(t_to, int(time.time()) + 60)
                con = db()
                rows = con.execute(
                    "SELECT ts,v,a,p,soc,pv,load,grid,mode,tariff,ups,pwr FROM samples "
                    "WHERE ts>=? AND ts<=? ORDER BY ts", (t_from, t_to)).fetchall()
                con.close()
                hdr = ["time", "v", "a", "w", "soc", "pv", "load", "grid", "mode", "tariff", "ups", "pwr"]
                out = []
                for r in rows:
                    row = [datetime.fromtimestamp(r[0], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")]
                    row += [("" if x is None else x) for x in r[1:]]
                    out.append(row)
                return self._csv(out, hdr)
        return self._send(404, json.dumps({"error": "not found"}))

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/bms":
            try:
                n = int(self.headers.get("Content-Length", "0"))
                d = json.loads(self.rfile.read(n) or b"{}")
                ok = 0 <= float(d["soc"]) <= 100 and len(d["cells"]) == 4
            except Exception:
                ok = False
            if not ok:
                return self._send(400, json.dumps({"error": "bad bms frame"}))
            d["rx_ts"] = time.time()
            with LOCK:
                BMS.clear()
                BMS.update(d)
            try:
                with open(BMS_PATH + ".tmp", "w", encoding="utf-8") as f:
                    json.dump(d, f)
                os.replace(BMS_PATH + ".tmp", BMS_PATH)
            except Exception:
                pass
            return self._send(200, json.dumps({"ok": True}))
        if path == "/api/inverter":
            try:
                n = int(self.headers.get("Content-Length", "0"))
                d = json.loads(self.rfile.read(n) or b"{}")
            except Exception:
                d = {}
            if isinstance(d, dict) and d:
                d["rx_ts"] = time.time()
                with LOCK:
                    INV.clear()
                    INV.update(d)
                    STATE["inverter"] = dict(d)
            return self._send(200, json.dumps({"ok": True}))
        if path != "/api/control":
            return self._send(404, json.dumps({"error": "not found"}))
        if not self._pin_ok():
            return self._send(401, json.dumps({"error": "pin"}))
        try:
            n = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            body = {}
        action = str(body.get("action", ""))
        with LOCK:
            cfg = CFG
            live = STATE.get("source") == "tuya"
            allowed = bool(cfg.get("control_enabled"))
        if action == "set_soc":
            try:
                val = float(body.get("value"))
            except Exception:
                return self._send(400, json.dumps({"error": "brak value"}))
            if not (0 <= val <= 100):
                return self._send(400, json.dumps({"error": "0-100"}))
            with LOCK:
                if TUYA is not None:
                    TUYA.soc = val
                    TUYA._save_soc()
                    STATE["soc"] = round(val, 1)
            return self._send(200, json.dumps({"ok": True, "soc": val}))
        if action in ("auto_on", "auto_off"):
            with LOCK:
                CFG["auto"] = action == "auto_on"
            save_cfg(CFG)
            with LOCK:
                STATE["auto"] = CFG["auto"]
            return self._send(200, json.dumps({"ok": True, "auto": CFG["auto"]}))
        if not live:
            # demo: przelacz stan symulatora (tylko wizualnie)
            with LOCK:
                if action == "ups_on":
                    SIM.ups = True
                elif action == "ups_off":
                    SIM.ups = False
                elif action == "pwr_on":
                    SIM.pwr = True
                elif action == "pwr_off":
                    SIM.pwr = False
                elif action == "force_charge":
                    SIM.ups, SIM.pwr = True, True
            return self._send(200, json.dumps({"ok": True, "demo": True}))
        if not allowed:
            return self._send(403, json.dumps({"error": "sterowanie wylaczone (control_enabled=false)"}))
        role = {"ups_on": ("ups", True), "ups_off": ("ups", False),
                "pwr_on": ("pwr", True), "pwr_off": ("pwr", False),
                "force_charge": ("pwr", True)}.get(action)
        if not role:
            return self._send(400, json.dumps({"error": "nieznana akcja"}))
        try:
            TUYA.set_switch(role[0], role[1])
            if action == "force_charge":
                TUYA.set_switch("ups", True)
            return self._send(200, json.dumps({"ok": True}))
        except Exception as exc:
            return self._send(500, json.dumps({"error": str(exc)}))


def save_cfg(cfg):
    tmp = CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    os.replace(tmp, CONFIG_PATH)
    global CFG_MTIME
    CFG_MTIME = os.path.getmtime(CONFIG_PATH)


def main():
    load_cfg()
    db().close()
    t = threading.Thread(target=collector, daemon=True)
    t.start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print("PowerWall dashboard on :%d (source config: %s)" % (PORT, CONFIG_PATH), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
