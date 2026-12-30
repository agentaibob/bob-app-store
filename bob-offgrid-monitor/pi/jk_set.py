#!/usr/bin/env python3
"""Zapis zaakceptowanych ustawień JK BMS, pojedynczo, z weryfikacją odczytem."""
import struct, sys, time
import jk_att as J

# nazwa, rejestr, offset w ramce 0x01, mnożnik, wartość  (kolejność ma znaczenie)
PLAN = [("max prąd ładowania",0x0C,50,1000,55)]
frames = {}

class A(J.Att):
    def feed(self, data):
        if bytes(data[:4]) == b"\xaa\x55\x90\xeb": print("   ACK", bytes(data[:20]).hex())
        self.buf.extend(data)
        while True:
            i = self.buf.find(b"\x55\xaa\xeb\x90")
            if i < 0: return
            del self.buf[:i]
            if len(self.buf) < 300: return
            fb = bytes(self.buf[:300])
            if sum(fb[:299]) & 0xFF != fb[299]:
                del self.buf[:4]; continue
            del self.buf[:300]
            frames[fb[4]] = fb

def pump(a, sec, stop=lambda: False):
    end = time.time() + sec
    while time.time() < end and not stop():
        a.recv(0.5)

def cmd(a, data):
    a.s.send(struct.pack("<BH", 0x52, 0x0012) + data)

def connect():
    for n in range(6):
        s = None
        try:
            s = J.att_connect(); a = A(s)
            a.request(struct.pack("<BH", 0x02, 247), 0x03)
            a.request(struct.pack("<BH", 0x12, 0x0013) + b"\x01\x00", 0x13)
            cmd(a, J.mkcmd(0x97)); pump(a, 3)
            return s, a, settings(a)
        except Exception as exc:
            print("próba", n + 1, exc)
            if s: s.close()
            time.sleep(8)
    sys.exit("brak połączenia z BMS")

def settings(a):
    for _ in range(3):
        frames.pop(1, None)
        cmd(a, J.mkcmd(0x96)); pump(a, 6, lambda: 1 in frames)
        if 1 in frames: return frames[1]
    raise RuntimeError("brak ramki ustawień")

def val(fb, off, mul):
    return struct.unpack_from("<i", fb, off)[0] / mul

s, a, fb = connect()
try:
    for name, reg, off, mul, new in PLAN:
        if name == "UVP" and val(fb, 14, 1000) <= new:  # UVP musi być niżej niż powrót UVP
            print("--", name, "pominięte: powrót UVP nieustawiony"); continue
        old = val(fb, off, mul)
        if abs(old - new) < 0.0005:
            print("=", name, new, "(już ustawione)"); continue
        f = bytearray(20); f[0:4] = b"\xaa\x55\x90\xeb"; f[4] = reg; f[5] = 4
        f[6:10] = struct.pack("<i", int(round(new * mul))); f[19] = sum(f[:19]) & 0xFF
        pump(a, 3)                      # cisza po odczycie, inaczej BMS gubi zapis
        before = fb
        cmd(a, bytes(f)); pump(a, 3)
        fb = settings(a)
        other = [o for o in range(6, 142, 4) if o != off and before[o:o+4] != fb[o:o+4]]
        if other:
            sys.exit("STOP: zmieniło się też inne pole, offsety %s" % other)
        got = val(fb, off, mul)
        ok = abs(got - new) < 0.0005
        print("OK " if ok else "BŁĄD ", name, old, "->", got)
        if not ok and abs(got - old) > 0.0005:
            sys.exit("STOP: BMS zapisał inną wartość niż wysłana")
    print("pojemność Ah:", val(fb, 130, 1000), "| max ład. A:", val(fb, 50, 1000), "| chg/dis/bal:", fb[118], fb[122], fb[126])
    frames.pop(2, None); cmd(a, J.mkcmd(0x96)); pump(a, 8, lambda: 2 in frames)
    if 2 in frames:
        c = J.parse_cell(frames[2], {"hw": "15H"})
        print("po: SOC", c["soc"], "V", c["pack_v"], "A", c["current"], "ogniwa", c["cells"], "MOSFET", c["chg_mosfet"], c["dis_mosfet"])
finally:
    s.close()
