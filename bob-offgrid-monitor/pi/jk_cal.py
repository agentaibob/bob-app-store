#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Kalibracja napięcia JK BMS (rejestr 0x64, mV). Użycie: jk_cal.py 12.97 [--write]
Bez --write tylko odczytuje i pokazuje ramkę, która zostałaby wysłana."""
import struct
import sys
import time

import jk_att as J


def frame(reg, value):
    f = bytearray(20)
    f[0:4] = b"\xaa\x55\x90\xeb"
    f[4], f[5] = reg, 4
    f[6:10] = struct.pack("<I", value)
    f[19] = sum(f[:19]) & 0xFF
    return bytes(f)


def read(a):
    a.cell = None
    a.s.send(struct.pack("<BH", 0x52, 0x0012) + J.mkcmd(0x96))
    end = time.time() + 12
    while a.cell is None and time.time() < end:
        a.recv(0.5)
    if a.cell is None:
        raise RuntimeError("brak odczytu z BMS")
    return a.cell


def main():
    volts = float(sys.argv[1].replace(",", "."))
    for attempt in range(5):
        try:
            s = J.att_connect()
            try:
                a = J.Att(s)
                a.request(struct.pack("<BH", 0x02, 247), 0x03)
                a.request(struct.pack("<BH", 0x12, 0x0013) + b"\x01\x00", 0x13)
                a.s.send(struct.pack("<BH", 0x52, 0x0012) + J.mkcmd(0x97))
                end = time.time() + 4
                while a.dev is None and time.time() < end:
                    a.recv(0.5)
                before = read(a)
            except Exception:
                s.close()
                raise
            if "--write" not in sys.argv:
                s.close()
            break
        except Exception as exc:
            print("próba", attempt + 1, "nieudana:", exc)
            time.sleep(5)
    else:
        sys.exit("nie udało się odczytać BMS")
    if abs(volts - before["pack_v"]) > 0.4:
        sys.exit("odrzucone: %.2f V różni się o ponad 0,4 V od BMS %.2f V" % (volts, before["pack_v"]))
    f = frame(0x64, int(round(volts * 1000)))
    print("przed: %.2f V, ogniwa %s" % (before["pack_v"], before["cells"]))
    print("ramka:", f.hex())
    if "--write" not in sys.argv:
        print("TEST - nic nie zapisano")
        return
    a.s.send(struct.pack("<BH", 0x52, 0x0012) + f)     # zapis wysyłany tylko raz
    end = time.time() + 6
    while time.time() < end:
        a.recv(0.5)
    after = read(a)
    print("po:    %.2f V, ogniwa %s" % (after["pack_v"], after["cells"]))
    s.close()


if __name__ == "__main__":
    main()
