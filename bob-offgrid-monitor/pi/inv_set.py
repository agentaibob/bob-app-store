#!/usr/bin/env python3
"""Zapis zaakceptowanych rejestrów inwertera, pojedynczo, z weryfikacją."""
import sys, time, serial
import inv_modbus as m

PLAN = [(20132, 700, 500, "max łączny prąd 0.1A"), (10108, 600, 500, "max prąd PV 0.1A"),
        (10111, 200, 315, "pojemność Ah"), (20111, 2, 1, "tryb sieci (1=UPS)")]

def rd(s, a):
    r = m.read_block(s, a, 1)
    if r is None:
        sys.exit("brak odczytu %d - STOP" % a)
    return r[0]

with serial.Serial(m.PORT, m.BAUD, timeout=1) as s:
    for addr, expect, new, name in PLAN:
        old = rd(s, addr)
        if old == new:
            print("=", addr, name, new); continue
        if old != expect:
            sys.exit("STOP: %d ma %d, oczekiwano %d" % (addr, old, expect))
        req = bytes([m.SLAVE, 6, addr >> 8, addr & 255, new >> 8, new & 255])
        req += m.crc16(req)
        s.reset_input_buffer(); s.write(req); time.sleep(0.5)
        resp = s.read(100)
        time.sleep(1.0)
        got = rd(s, addr)
        print("OK" if got == new else "BŁĄD", addr, name, old, "->", got, "| odp", resp.hex())
        if got != new:
            sys.exit("STOP")
