#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""JK BMS po BLE: surowy ATT przez gniazdo L2CAP (CID 4), bez bleak/BlueZ GATT.

  jk_att.py --once [-v]   jeden odczyt, JSON na stdout
  jk_att.py               pętla: co ~30 s łączy, czyta, rozłącza, POST /api/bms
"""
import ctypes
import ctypes.util
import json
import socket
import struct
import sys
import time
import urllib.request

ADDR = "AA:BB:CC:DD:EE:FF"
API = "http://UMBREL_IP:8790/api/bms"
ONCE = "--once" in sys.argv
VERBOSE = "-v" in sys.argv

libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)


class SockaddrL2(ctypes.Structure):
    _fields_ = [("family", ctypes.c_ushort), ("psm", ctypes.c_ushort),
                ("bdaddr", ctypes.c_ubyte * 6), ("cid", ctypes.c_ushort),
                ("bdaddr_type", ctypes.c_ubyte)]


def sockaddr(addr, addr_type):
    raw = bytes.fromhex(addr.replace(":", ""))[::-1]
    return SockaddrL2(socket.AF_BLUETOOTH, 0, (ctypes.c_ubyte * 6)(*raw), 4, addr_type)


def log(*a):
    if VERBOSE:
        print(*a, file=sys.stderr, flush=True)


def att_connect(timeout=15):
    s = socket.socket(socket.AF_BLUETOOTH, socket.SOCK_SEQPACKET, socket.BTPROTO_L2CAP)
    for name, sa in (("bind", sockaddr("00:00:00:00:00:00", 1)), ("connect", sockaddr(ADDR, 1))):
        if name == "connect":
            # limit czasu dla blokującego connect()
            s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, struct.pack("ll", timeout, 0))
        if getattr(libc, name)(s.fileno(), ctypes.byref(sa), ctypes.sizeof(sa)) != 0:
            err = ctypes.get_errno()
            s.close()
            raise OSError(err, "%s: %s" % (name, __import__("os").strerror(err)))
    return s


class Att:
    def __init__(self, s):
        self.s = s
        self.buf = bytearray()
        self.cell = None
        self.dev = None
        self.notif = 0

    def recv(self, timeout):
        self.s.settimeout(timeout)
        try:
            p = self.s.recv(600)
        except (socket.timeout, BlockingIOError):
            return None
        if not p:
            raise OSError("BMS rozłączył")
        op = p[0]
        if op == 0x1B:
            self.notif += 1
            self.feed(p[3:])
        elif op == 0x02:  # BMS prosi o MTU
            self.s.send(struct.pack("<BH", 0x03, 247))
        elif op in (0x04, 0x06, 0x08, 0x0A, 0x10, 0x12):  # zapytania od drugiej strony
            self.s.send(struct.pack("<BBHB", 0x01, op, 0, 0x06))
        elif op == 0x1D:
            self.s.send(b"\x1e")
        return p

    def request(self, pdu, rsp_op, timeout=5):
        self.s.send(pdu)
        end = time.time() + timeout
        while time.time() < end:
            p = self.recv(max(0.1, end - time.time()))
            if p is None:
                break
            if p[0] == rsp_op or (p[0] == 0x01 and len(p) > 1 and p[1] == pdu[0]):
                return p
        return None

    def characteristics(self):
        out, start = [], 1
        while start <= 0xFFFF:
            p = self.request(struct.pack("<BHHH", 0x08, start, 0xFFFF, 0x2803), 0x09)
            if p is None or p[0] != 0x09:
                break
            size = p[1]
            for i in range(2, len(p), size):
                e = p[i:i + size]
                decl, props, val = struct.unpack_from("<HBH", e, 0)
                uuid = e[5:][::-1].hex()
                out.append((decl, props, val, uuid))
            start = out[-1][0] + 1
        return out

    def descriptors(self, start, end):
        p = self.request(struct.pack("<BHH", 0x04, start, end), 0x05)
        if p is None or p[0] != 0x05 or p[1] != 1:
            return []
        return [struct.unpack_from("<HH", p, i) for i in range(2, len(p), 4)]

    def feed(self, data):
        self.buf.extend(data)
        while True:
            i = self.buf.find(b"\x55\xaa\xeb\x90")
            if i < 0:
                if len(self.buf) > 3:
                    del self.buf[:-3]
                return
            if i:
                del self.buf[:i]
            if len(self.buf) < 300:
                return
            fb = bytes(self.buf[:300])
            if (sum(fb[:299]) & 0xFF) != fb[299]:
                log("zła suma kontrolna ramki typu", fb[4])
                del self.buf[:4]
                continue
            del self.buf[:300]
            log("ramka typu", fb[4])
            if fb[4] == 0x03:
                self.dev = parse_device(fb)
            elif fb[4] == 0x02:
                self.cell = parse_cell(fb, self.dev)


def cstr(b):
    return b.split(b"\0")[0].decode(errors="ignore")


def parse_device(fb):
    # celowo nie zwracamy haseł/PIN, które ramka też zawiera
    return {"model": cstr(fb[6:22]), "hw": cstr(fb[22:30]), "sw": cstr(fb[30:38])}


def parse_cell(fb, dev):
    major = 11
    if dev:
        try:
            major = int(dev["hw"].split(".")[0])
        except ValueError:
            pass
    wide = major >= 11                      # JK02_32S / JK02_24S
    o = 32 if wide else 0
    u16 = lambda i: struct.unpack_from("<H", fb, i)[0]
    s16 = lambda i: struct.unpack_from("<h", fb, i)[0]
    u32 = lambda i: struct.unpack_from("<I", fb, i)[0]
    s32 = lambda i: struct.unpack_from("<i", fb, i)[0]
    mask = u32(70 if wide else 54)
    cells = [round(u16(6 + i * 2) / 1000.0, 3) for i in range(32 if wide else 24) if (mask >> i) & 1]
    pack = u32(118 + o) / 1000.0
    cur = s32(126 + o) / 1000.0
    return {
        "pack_v": round(pack, 2), "current": round(cur, 2), "power": round(pack * cur, 1),
        "soc": fb[141 + o], "remaining_ah": round(u32(142 + o) / 1000.0, 1),
        "nominal_ah": round(u32(146 + o) / 1000.0, 1), "cycles": u32(150 + o),
        "soh": fb[158 + o], "cells": cells,
        "t1": s16(130 + o) / 10.0, "t2": s16(132 + o) / 10.0,
        "t_mos": s16(144 if wide else 134) / 10.0,
        "balance_a": round(s16(138 + o) / 1000.0, 3), "balancing": fb[140 + o],
        "chg_mosfet": bool(fb[166 + o]), "dis_mosfet": bool(fb[167 + o]),
        "frame": "32S" if wide else "24S", "ts": int(time.time()),
    }


def mkcmd(cmd):
    f = bytearray(20)
    f[0:4] = b"\xaa\x55\x90\xeb"
    f[4] = cmd
    f[19] = sum(f[:19]) & 0xFF
    return bytes(f)


def session(on_cell):
    s = att_connect()
    log("połączono L2CAP/ATT")
    try:
        a = Att(s)
        mtu = a.request(struct.pack("<BH", 0x02, 247), 0x03)
        log("MTU", mtu.hex() if mtu else None)
        chars = a.characteristics()
        for c in chars:
            log("char decl=0x%04x props=0x%02x val=0x%04x uuid=%s" % c)
        ffe1 = [c for c in chars if c[3].endswith("ffe1") or c[3][4:8] == "ffe1"]
        notify = next((c for c in ffe1 if c[1] & 0x10), None)
        write = next((c for c in ffe1 if c[1] & 0x0C), None)
        if not notify or not write:
            raise RuntimeError("brak FFE1 (znaleziono %d charakterystyk)" % len(chars))
        nxt = min([c[0] for c in chars if c[0] > notify[2]] + [notify[2] + 4])
        descs = a.descriptors(notify[2] + 1, nxt - 1)
        log("deskryptory", ["0x%04x:%04x" % d for d in descs])
        cccd = next((h for h, u in descs if u == 0x2902), notify[2] + 1)
        r = a.request(struct.pack("<BH", 0x12, cccd) + b"\x01\x00", 0x13)
        log("CCCD", hex(cccd), r.hex() if r else None)

        def send(cmd):
            if write[1] & 0x04:
                a.s.send(struct.pack("<BH", 0x52, write[2]) + mkcmd(cmd))
            else:
                log("write rsp", a.request(struct.pack("<BH", 0x12, write[2]) + mkcmd(cmd), 0x13))

        def pump(sec, stop):
            end = time.time() + sec
            while time.time() < end and not stop():
                a.recv(0.5)

        send(0x97)
        pump(4, lambda: a.dev is not None)
        send(0x96)
        last_rx = time.time()
        while True:
            pump(2, lambda: a.cell is not None)
            if a.cell is not None:
                last_rx = time.time()
                on_cell(a.cell, a.dev)
                return                      # rozłączamy, żeby apka JK mogła się połączyć
            elif time.time() - last_rx > 15:
                raise RuntimeError("brak ramki cell info (notyfikacji: %d, bufor: %d B, dev: %s)"
                                   % (a.notif, len(a.buf), a.dev))
    finally:
        s.close()


def emit(cell, dev):
    body = dict(cell)
    body["device"] = dev
    if ONCE:
        print(json.dumps(body, ensure_ascii=False))
        return
    try:
        req = urllib.request.Request(API, data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=6).read()
    except Exception as exc:
        print("POST ERR", repr(exc)[:150], flush=True)


def main():
    if ONCE:
        session(emit)
        return
    while True:
        try:
            session(emit)
            time.sleep(10)
        except Exception as exc:
            print(time.strftime("%H:%M:%S"), "ERR", repr(exc)[:200], flush=True)
            time.sleep(10)


if __name__ == "__main__":
    main()
