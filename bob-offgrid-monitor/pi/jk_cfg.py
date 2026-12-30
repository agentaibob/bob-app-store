#!/usr/bin/env python3
"""Tylko odczyt ustawień JK BMS (ramka 0x01)."""
import json, struct, time
import jk_att as J

NAMES = [(6,'smart_sleep_v',1e-3),(10,'uvp',1e-3),(14,'uvpr',1e-3),(18,'ovp',1e-3),(22,'ovpr',1e-3),(26,'bal_delta',1e-3),
 (30,'soc100_v',1e-3),(34,'soc0_v',1e-3),(38,'rcv',1e-3),(42,'rfv',1e-3),(46,'power_off_v',1e-3),
 (50,'max_chg_a',1e-3),(54,'chg_ocp_delay_s',1),(58,'chg_ocp_rec_s',1),(62,'max_dis_a',1e-3),(66,'dis_ocp_delay_s',1),
 (70,'dis_ocp_rec_s',1),(74,'scp_rec_s',1),(78,'max_bal_a',1e-3),(82,'chg_otp',.1),(86,'chg_otpr',.1),(90,'dis_otp',.1),
 (94,'dis_otpr',.1),(98,'chg_utp',.1),(102,'chg_utpr',.1),(106,'mos_otp',.1),(110,'mos_otpr',.1),(114,'cell_count',1),
 (118,'chg_switch',1),(122,'dis_switch',1),(126,'bal_switch',1),(130,'capacity_ah',1e-3),(134,'scp_delay_us',1),(138,'bal_start_v',1e-3)]

frames = {}
class A(J.Att):
    def feed(self, data):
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

for n in range(4):
    s = None
    try:
        s = J.att_connect(); a = A(s)
        a.request(struct.pack("<BH", 0x02, 247), 0x03)
        a.request(struct.pack("<BH", 0x12, 0x0013) + b"\x01\x00", 0x13)
        for cmd in (0x97, 0x96):
            a.s.send(struct.pack("<BH", 0x52, 0x0012) + J.mkcmd(cmd))
            end = time.time() + (4 if cmd == 0x97 else 10)
            while time.time() < end and not (cmd == 0x96 and 1 in frames and 2 in frames):
                a.recv(0.5)
    except Exception as exc:
        print("próba", n + 1, exc)
    finally:
        if s: s.close()
    if 1 in frames: break
    time.sleep(8)
fb = frames[1]
out = {k: round(struct.unpack_from("<i", fb, o)[0] * f, 3) for o, k, f in NAMES}
out["flags282"] = struct.unpack_from("<H", fb, 282)[0]
out["precharge_s"] = struct.unpack_from("<I", fb, 274)[0]
out["wire_res_mohm"] = [struct.unpack_from("<I", fb, 142 + i * 4)[0] / 1000 for i in range(4)]
print(json.dumps(out))
if 2 in frames:
    c = frames[2]
    print("cell_res_mohm", [struct.unpack_from("<H", c, 80 + i * 2)[0] / 1000 for i in range(4)], "errors", c[166:170].hex())
