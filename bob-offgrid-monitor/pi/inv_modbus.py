#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Czyta inwerter VOLT SINUS PRO ULTRA po Modbus RTU (USB-B -> /dev/ttyUSB0)
i wysyla odczyty do PowerWall: POST /api/inverter.

Tryb: inv_modbus.py --once   (JSON na stdout)
      inv_modbus.py          (petla co 10 s + POST)
"""
import json
import struct
import sys
import time
import urllib.request

import serial

PORT = "/dev/serial/by-id/usb-1a86_USB_Serial-if00-port0"
BAUD = 19200
SLAVE = 4
API = "http://UMBREL_IP:8790/api/inverter"
ONCE = "--once" in sys.argv

WORK_STATES = {0: "PowerOn", 1: "SelfTest", 2: "OffGrid", 3: "GridTie", 4: "ByPass",
               5: "Stop", 6: "GridCharging"}
CHARGE_PHASES = {0: "Stop", 1: "Absorb", 2: "Float", 3: "EQ"}
MPPT_STATES = {0: "Stop", 1: "MPPT", 2: "Limiting"}
USE_MODES = {1: "SBU", 2: "SUB", 3: "UTI", 4: "SOL"}
CHG_SRC = {0: "Solar first", 2: "PV+Utility", 3: "Only solar"}


def crc16(b):
    crc = 0xFFFF
    for x in b:
        crc ^= x
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if crc & 1 else crc >> 1
    return struct.pack("<H", crc)


def read_block(s, addr, count):
    req = bytes([SLAVE, 3, (addr >> 8) & 0xFF, addr & 0xFF, (count >> 8) & 0xFF, count & 0xFF])
    req += crc16(req)
    for _try in range(3):
        s.reset_input_buffer()
        s.write(req)
        time.sleep(0.30)
        r = s.read(400)
        if len(r) >= 5 and r[0] == SLAVE and r[1] == 3:
            n = r[2]
            data = r[3:3 + n]
            if len(data) == n and crc16(r[:3 + n]) == r[3 + n:5 + n]:
                return list(struct.unpack(">" + str(n // 2) + "H", data))
        time.sleep(0.1)
    return None


def s16(x):
    return x - 65536 if x >= 32768 else x


def ver(x):
    return "%d.%02d.%02d" % (x // 10000, (x // 100) % 100, x % 100)


def decode(b1, b2, b3, b4, b5, b6):
    d = {}
    if b1 and len(b1) >= 35:
        d.update({
            "work_state": b1[0], "work_state_text": WORK_STATES.get(b1[0], str(b1[0])),
            "ac_grade": b1[1], "rated_va": b1[2],
            "batt_v": b1[4] / 10.0, "inv_v": b1[5] / 10.0, "grid_v": b1[6] / 10.0,
            "bus_v": b1[7] / 10.0, "ctrl_a": b1[8] / 10.0, "inv_a": b1[9] / 10.0,
            "grid_a": b1[10] / 10.0, "load_a": b1[11] / 10.0,
            "p_inv": s16(b1[12]), "p_grid": s16(b1[13]), "p_load": s16(b1[14]),
            "load_pct": b1[15] / 100.0,
            "s_inv": b1[16], "s_grid": b1[17], "s_load": b1[18],
            "q_inv": s16(b1[20]), "q_grid": s16(b1[21]), "q_load": s16(b1[22]),
            "f_inv": b1[24] / 100.0, "f_grid": b1[25] / 100.0,
            "temp_ac": b1[32], "temp_trafo": b1[33], "temp_dc": b1[34],
        })
    if b2 and len(b2) >= 6:
        d["relays"] = {"inv": b2[0], "grid": b2[1], "load": b2[2], "n_line": b2[3],
                       "dc": b2[4], "earth": b2[5]}
    if b3 and len(b3) >= 22:
        def kwh(i):
            return round((b3[i] * 1000.0) + (b3[i + 1] * 0.1), 2)
        d["energies"] = {"charge_kwh": kwh(0), "discharge_kwh": kwh(2), "buy_kwh": kwh(4),
                         "sell_kwh": kwh(6), "load_kwh": kwh(8), "selfuse_kwh": kwh(10),
                         "pv_sell_kwh": kwh(12), "grid_charge_kwh": kwh(14)}
        d["errors"] = [b3[16], b3[17], b3[18]]
        d["warnings"] = [b3[20], b3[21]]
    if b4 and len(b4) >= 11:
        d.update({
            "serial": "%d-%d" % (b4[0], b4[1]), "hw_ver": ver(b4[2]), "sw_ver": ver(b4[3]),
            "batt_power": s16(b4[4]), "batt_current": s16(b4[5]), "batt_grade": b4[6],
            "rated_w": b4[8], "protocol": ver(b4[9]), "arrow": b4[10],
        })
    if b5 and len(b5) >= 21:
        d["charger"] = {
            "state": b5[0], "mppt": b5[1], "mppt_text": MPPT_STATES.get(b5[1], str(b5[1])),
            "phase": b5[2], "phase_text": CHARGE_PHASES.get(b5[2], str(b5[2])),
            "pv_v": b5[4] / 10.0, "batt_v": b5[5] / 10.0, "amp": b5[6] / 10.0,
            "watt": b5[7], "temp_rad": b5[8], "temp_ext": b5[9],
            "batt_relay": b5[10], "pv_relay": b5[11],
            "err": b5[12], "warn": b5[13], "rated_a": b5[15] / 10.0,
            "pv_kwh": round(b5[16] * 1000.0 + b5[17] * 0.1, 2),
        }
    if b6 and len(b6) >= 36:
        d["settings"] = {
            "use_mode": b6[0], "use_mode_text": USE_MODES.get(b6[0], str(b6[0])),
            "grid_protect": b6[2], "solar_aim": b6[3],
            "stop_discharge_v": b6[9] / 10.0, "stop_charge_v": b6[10] / 10.0,
            "grid_max_a": b6[16] / 10.0, "batt_low_v": b6[18] / 10.0, "batt_high_v": b6[19] / 10.0,
            "max_total_a": b6[23] / 10.0, "sys_setting": b6[33],
            "chg_source": b6[34], "chg_source_text": CHG_SRC.get(b6[34], str(b6[34])),
            "pv_balance": b6[35],
        }
    d["ts"] = int(time.time())
    return d


def read_all(s):
    return decode(read_block(s, 25201, 35), read_block(s, 25237, 6),
                  read_block(s, 25245, 22), read_block(s, 25269, 11),
                  read_block(s, 15201, 21), read_block(s, 20109, 36))


def main():
    while True:
        try:
            with serial.Serial(PORT, BAUD, timeout=1.0) as s:
                while True:
                    d = read_all(s)
                    if ONCE:
                        print(json.dumps(d, ensure_ascii=False))
                        return
                    if "work_state" in d:
                        try:
                            req = urllib.request.Request(API, data=json.dumps(d).encode(),
                                                         headers={"Content-Type": "application/json"})
                            urllib.request.urlopen(req, timeout=5).read()
                        except Exception as exc:
                            print("POST ERR", repr(exc)[:150], flush=True)
                    time.sleep(10)
        except Exception as exc:
            print(time.strftime("%H:%M:%S"), "ERR", repr(exc)[:200], flush=True)
            time.sleep(5)


if __name__ == "__main__":
    main()
