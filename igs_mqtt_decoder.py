#!/usr/bin/env python3
"""
AG-Sense - INGICS iGS03MP MQTT subscriber + BLE payload decoder.

Decodes:
  * KKM KSensor   (Eddystone UUID 0xFEAA, frame 0x21)  - battery / temp / humidity / accel
  * Jimi K7800P   (manufacturer ID 0x7E7D)             - temp / humidity / door / light
  * "P T EN" temp (service data UUID 0x2A6E)           - temperature
  * INGICS iBS08AD-A (manufacturer ID 0x082C, 88BC, model 0x53)
                    4-20mA input -> current, temperature (scaled), battery

Modes:
  1) Live from EMQX:
       export MQTT_PASS='...'
       python3 igs_mqtt_decoder.py mqtt --user igs03mp
  2) Offline test on a Diagnostic-tab log (time,mac,rssi,payload):
       python3 igs_mqtt_decoder.py file capture.txt

Output: one JSON line per decoded reading on stdout, and appended to readings.csv.
Door/light changes: printed as "### EVENT", appended to events.csv, last state kept in
state.json, and the last 50 changes published (retained) to agsense/events/igs03mp
for the dashboard's change log.
Requires (for mqtt mode only):  pip install paho-mqtt
"""
import argparse, csv, json, os, ssl, sys, threading, time
from datetime import datetime, timezone

DEFAULT_HOST = "a121b314.ala.eu-central-1.emqxsl.com"
DEFAULT_PORT = 8883
DEFAULT_TOPIC = "agsense/igs03mp/#"
CSV_FIELDS = ["ts", "gateway", "mac", "rssi", "type", "name", "battery_mv", "current_ma", "temp_raw",
              "temp_c", "hum_pct", "door_open", "light", "acc_x", "acc_y", "acc_z", "extra"]

names = {}  # MAC -> device name (learned from scan responses, if active scan is on)


# ---------------------------------------------------------------- helpers
def i16be(b, o):
    v = (b[o] << 8) | b[o + 1]
    return v - 0x10000 if v & 0x8000 else v

def i16le(b, o):
    v = b[o] | (b[o + 1] << 8)
    return v - 0x10000 if v & 0x8000 else v

def ad_structures(raw: bytes):
    """Yield (ad_type, data) from a raw BLE advertising payload."""
    i = 0
    while i < len(raw):
        ln = raw[i]
        if ln == 0 or i + 1 + ln > len(raw):
            break
        yield raw[i + 1], raw[i + 2:i + 1 + ln]
        i += 1 + ln


# ---------------------------------------------------------------- decoders
def decode_kksensor(d: bytes):
    """KKM KSensor frame (after the FEAA UUID): 21 | ver | mask | fields..."""
    if len(d) < 3 or d[0] != 0x21:
        return None
    mask, p, r = d[2], 3, {"type": "KKM_KSensor"}
    try:
        if mask & 0x01:  # battery mV, uint16 BE
            r["battery_mv"] = (d[p] << 8) | d[p + 1]; p += 2
        if mask & 0x02:  # temperature, signed 8.8 fixed point
            r["temp_c"] = round(i16be(d, p) / 256, 2); p += 2
        if mask & 0x04:  # humidity, 8.8 fixed point
            r["hum_pct"] = round(i16be(d, p) / 256, 2); p += 2
        if mask & 0x08:  # accelerometer X/Y/Z in mg, signed BE
            r["acc_x"], r["acc_y"], r["acc_z"] = i16be(d, p), i16be(d, p + 2), i16be(d, p + 4); p += 6
        # bits 4-6 inferred from captured frames, NOT verified against KKM spec
        if mask & 0x10:
            r["extra"] = f"bit4=0x{d[p]:02X}"; p += 1
        if mask & 0x20:
            r["extra"] = (r.get("extra", "") + f" bit5=0x{d[p]:02X}").strip(); p += 1
        if mask & 0x40:
            r["extra"] = (r.get("extra", "") + f" bit6={(d[p] << 8) | d[p + 1]}").strip(); p += 2
        if p < len(d):
            r["extra"] = (r.get("extra", "") + f" tail={d[p:].hex().upper()}").strip()
    except IndexError:
        r["extra"] = f"truncated mask=0x{mask:02X}"
    # out-of-range temperature (e.g. 0x81FF = -126 C) = probe missing / error
    if "temp_c" in r and not -60 <= r["temp_c"] <= 125:
        r["extra"] = (r.get("extra", "") + f" invalid_temp={r.pop('temp_c')}").strip()
        r.pop("hum_pct", None)
    # 0x0000 temp+hum usually means "no T/H sensor" - keep raw but flag it
    if r.get("temp_c") == 0 and r.get("hum_pct") == 0:
        r["extra"] = (r.get("extra", "") + " no_TH?").strip()
    return r

def decode_k7800p(d: bytes):
    """Jimi K7800P manufacturer data, company ID already stripped (same layout as K7800pParser.kt)."""
    if len(d) < 17:
        return None
    s = d[16]
    door, light = (s >> 2) & 3, s & 3
    return {
        "type": "Jimi_K7800P",
        "temp_c": i16le(d, 10) / 10,
        "hum_pct": i16le(d, 13) / 10,
        "door_open": {1: False, 2: True}.get(door),
        "light": {1: False, 2: True}.get(light),
    }

# ---- iBS08AD-A 4-20mA scaling: transmitter range that 4 mA .. 20 mA maps to.
# LEFOO LFH10 as wired here: -20..60 C (confirm against the transmitter's display).
AI_RANGE_C = (-20.0, 60.0)
AI_FAULT_UA = (3600, 21000)   # outside this = open loop / short / supply fault

# ---- per-sensor calibration: corrected = raw * gain + offset (degrees C)
# 2CD3AD0BC60F: 2-point check 2026-12-23 vs LFH10 display (8.3/8.7 fridge, 21.2-21.3/21.6 room)
CAL = {
    "2CD3AD0BC60F": {"offset": -0.4, "gain": 1.0},
}

def apply_cal(mac, reading):
    c = CAL.get(mac)
    if c and reading.get("temp_c") is not None:
        reading["temp_raw"] = reading["temp_c"]
        reading["temp_c"] = round(reading["temp_c"] * c.get("gain", 1.0) + c.get("offset", 0.0), 2)
    return reading

def decode_ibs08ad(d: bytes):
    """INGICS iBS08AD-A manufacturer data, company ID already stripped:
    88 BC | batt(2,LE,10mV) | flags | AA AA | current uA (2,LE) | ... | model 0x53 at [19]."""
    if len(d) < 20 or d[0] != 0x88 or d[1] != 0xBC or d[19] != 0x53:
        return None
    ua = d[7] | (d[8] << 8)
    lo, hi = AI_RANGE_C
    r = {"type": "INGICS_iBS08AD", "battery_mv": (d[2] | (d[3] << 8)) * 10,
         "current_ma": round(ua / 1000, 3)}
    if AI_FAULT_UA[0] <= ua <= AI_FAULT_UA[1]:
        r["temp_c"] = round(lo + (ua - 4000) * (hi - lo) / 16000, 2)
        r["loop_ok"] = True
    else:
        r["loop_ok"] = False
        r["extra"] = f"loop fault ({ua} uA)"
    return r

def decode_payload(raw_hex: str):
    """Return (reading_dict or None, name or None)."""
    try:
        raw = bytes.fromhex(raw_hex)
    except ValueError:
        return None, None
    name = None
    reading = None
    for t, data in ad_structures(raw):
        if t in (0x08, 0x09):
            name = data.decode("ascii", "replace")
        elif t == 0x16 and len(data) >= 2:
            uuid = data[0] | (data[1] << 8)
            if uuid == 0xFEAA:
                reading = decode_kksensor(data[2:]) or reading
            elif uuid == 0x2A6E and len(data) >= 4:
                reading = {"type": "PTEN_Temp", "temp_c": i16le(data, 2) / 100}
        elif t == 0xFF and len(data) >= 2:
            cid = data[0] | (data[1] << 8)
            if cid == 0x7E7D:
                reading = decode_k7800p(data[2:]) or reading
            elif cid == 0x082C:
                reading = decode_ibs08ad(data[2:]) or reading
    return reading, name


# ---------------------------------------------------------------- output
class Sink:
    """Appends readings to CSV. A path containing {date} gives one file per day
    (e.g. readings-{date}.csv). An empty path disables the CSV."""
    def __init__(self, path, quiet=False):
        self.pattern, self.quiet, self.f, self.cur = path, quiet, None, None

    def _open(self):
        path = self.pattern.replace("{date}", datetime.now().strftime("%Y-%m-%d"))
        if path == self.cur:
            return
        if self.f:
            self.f.close()
        new = not os.path.exists(path)
        self.f = open(path, "a", newline="", encoding="utf-8")
        self.w = csv.DictWriter(self.f, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if new:
            self.w.writeheader()
        self.cur = path

    def emit(self, row):
        if not self.quiet:
            print(json.dumps(row, ensure_ascii=False), flush=True)
        if self.pattern:
            self._open()
            self.w.writerow(row)
            self.f.flush()

class EventLog:
    """Detects on/off state changes (door, light) and keeps a history of them.

    Saves:  state.json   - last known state per sensor (survives restarts, no false alarms)
            events.csv   - every change, forever
    Publishes the last MAX_EVENTS changes as one retained MQTT message, so the
    dashboard shows the history the moment it is opened, on any device.
    """
    WATCH = {"door_open": ("closed", "open"), "light": ("dark", "light"),
             "loop_ok": ("fault", "ok"), "online": ("lost", "ok")}
    STALE_TYPES = {"INGICS_iBS08AD", "Jimi_K7800P"}   # alert when these stop transmitting
    STALE_SEC = 300
    MAX_EVENTS = 50

    def __init__(self, state_path="state.json", csv_path="events.csv", topic="agsense/events/igs03mp"):
        self.state_path, self.csv_path, self.topic = state_path, csv_path, topic
        self.client = None
        self.lock = threading.Lock()
        self.last_seen = {}
        try:
            with open(state_path, encoding="utf-8") as f:
                saved = json.load(f)
            self.state, self.events = saved.get("state", {}), saved.get("events", [])
        except (OSError, ValueError):
            self.state, self.events = {}, []
        now = time.time()
        for mac, st in self.state.items():          # grace period after a restart
            if st.get("type") in self.STALE_TYPES:
                self.last_seen[mac] = now

    def check(self, row):
        with self.lock:
            if row.get("type") in self.STALE_TYPES:
                row["online"] = True
                self.last_seen[row["mac"]] = time.time()
            self._check(row)

    def tick(self):
        """Called every ~30 s: records 'online: ok -> lost' for silent sensors."""
        now = time.time()
        with self.lock:
            for mac, seen in list(self.last_seen.items()):
                st = self.state.get(mac, {})
                if now - seen > self.STALE_SEC and st.get("online", True):
                    self._check({"ts": datetime.now(timezone.utc).isoformat(), "mac": mac,
                                 "name": names.get(mac, ""), "type": st.get("type"), "online": False})

    def _check(self, row):
        mac, changed = row["mac"], []
        prev = self.state.setdefault(mac, {})
        if row.get("type"):
            prev["type"] = row["type"]
        for field, words in self.WATCH.items():
            new = row.get(field)
            if new is None:
                continue
            old = prev.get(field)
            if old is not None and old != new:
                ev = {"ts": row["ts"], "mac": mac, "name": row.get("name", ""), "field": field,
                      "from": words[int(old)], "to": words[int(new)]}
                changed.append(ev)
                print(f"### EVENT {ev['ts']} {mac} {field}: {ev['from']} -> {ev['to']}",
                      file=sys.stderr, flush=True)
            prev[field] = new
        if changed:
            self.events = (changed + self.events)[: self.MAX_EVENTS]
            new_file = not os.path.exists(self.csv_path)
            with open(self.csv_path, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=["ts", "mac", "name", "field", "from", "to"])
                if new_file:
                    w.writeheader()
                w.writerows(changed)
            self.publish()
        self.save()

    def save(self):
        try:
            with open(self.state_path, "w", encoding="utf-8") as f:
                json.dump({"state": self.state, "events": self.events}, f, ensure_ascii=False)
        except OSError:
            pass

    def publish(self):
        if self.client is not None:
            msg = json.dumps({"updated": datetime.now(timezone.utc).isoformat(), "events": self.events},
                             ensure_ascii=False)
            self.client.publish(self.topic, msg, qos=1, retain=True)

events = None  # set in main()

def handle_record(sink, ts, gateway, mac, rssi, raw_hex):
    reading, name = decode_payload(raw_hex)
    if name:
        names[mac] = name
    if not reading:
        return
    apply_cal(mac, reading)
    row = {"ts": ts, "gateway": gateway, "mac": mac, "rssi": int(rssi),
           "name": names.get(mac, ""), **reading}
    sink.emit(row)
    if events is not None:
        events.check(row)


# ---------------------------------------------------------------- iGS03MP plain-text report
def parse_report_lines(text: str):
    """$GPRP,<tag>,<gw>,<rssi>,<raw>[,<ts>]  - one or more lines per MQTT message."""
    for line in text.replace("\r", "\n").split("\n"):
        line = line.strip()
        if not line.startswith("$"):
            continue
        parts = line.split(",")
        if len(parts) < 5 or parts[0] == "$GPSR":
            continue
        rtype, tag, gw, rssi, raw = parts[:5]
        ts = None
        if len(parts) > 5 and parts[5].strip("*").isdigit():
            t = int(parts[5].strip("*"))
            ts = datetime.fromtimestamp(t / 1000 if t > 10**11 else t, timezone.utc).isoformat()
        yield ts or datetime.now(timezone.utc).isoformat(), gw, tag, rssi, raw

def collect_strings(obj):
    """For JSON content type: find any report strings inside the JSON."""
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, list):
        for x in obj:
            yield from collect_strings(x)
    elif isinstance(obj, dict):
        for x in obj.values():
            yield from collect_strings(x)


# ---------------------------------------------------------------- modes
def run_file(path, sink):
    with open(path, encoding="utf-8") as f:
        for line in f:
            p = line.strip().split(",")
            if len(p) >= 4 and p[3]:
                handle_record(sink, p[0], "diag", p[1], p[2], p[3])

def run_mqtt(args, sink):
    import paho.mqtt.client as mqtt
    password = os.environ.get("MQTT_PASS") or args.password
    if not password and args.password_file:
        with open(args.password_file, encoding="utf-8-sig") as pf:
            password = pf.read().strip()
    if not password:
        sys.exit("Set the password in the MQTT_PASS environment variable.")

    def on_connect(c, userdata, flags, rc, *a):
        print(f"# {datetime.now():%Y-%m-%d %H:%M:%S} connected rc={rc}, subscribing {args.topic}",
              file=sys.stderr, flush=True)
        c.subscribe(args.topic, qos=1)
        events.publish()  # refresh the retained history for the dashboard

    def on_message(c, userdata, msg):
        text = msg.payload.decode("utf-8", "replace")
        if text.lstrip().startswith(("{", "[")):
            try:
                text = "\n".join(collect_strings(json.loads(text)))
            except ValueError:
                pass
        for rec in parse_report_lines(text):
            handle_record(sink, *rec)

    try:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"agsense-sub-{int(time.time())}")
    except AttributeError:  # paho-mqtt < 2.0
        c = mqtt.Client(client_id=f"agsense-sub-{int(time.time())}")
    c.username_pw_set(args.user, password)
    if args.ca:
        c.tls_set(ca_certs=args.ca, tls_version=ssl.PROTOCOL_TLS_CLIENT)
    else:
        try:  # certifi bundle avoids missing root certs on older Windows servers
            import certifi
            c.tls_set(ca_certs=certifi.where(), tls_version=ssl.PROTOCOL_TLS_CLIENT)
        except ImportError:
            c.tls_set(tls_version=ssl.PROTOCOL_TLS_CLIENT)  # system CA store
    c.on_connect, c.on_message = on_connect, on_message
    events.client = c
    c.connect(args.host, args.port, keepalive=60)
    c.loop_start()
    while True:
        time.sleep(30)
        events.tick()

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    m = sub.add_parser("mqtt")
    m.add_argument("--host", default=DEFAULT_HOST)
    m.add_argument("--port", type=int, default=DEFAULT_PORT)
    m.add_argument("--user", required=True)
    m.add_argument("--password", help="prefer the MQTT_PASS env var")
    m.add_argument("--password-file", help="file that contains only the password")
    m.add_argument("--topic", default=DEFAULT_TOPIC)
    m.add_argument("--ca", help="EMQX CA certificate file (optional)")
    f = sub.add_parser("file")
    f.add_argument("path")
    ap.add_argument("--csv", default="readings.csv",
                    help='readings file; use {date} for daily files, "" to disable')
    ap.add_argument("--data-dir", default=".", help="folder for csv/state/events files")
    ap.add_argument("--quiet", action="store_true", help="do not print every reading (events still print)")
    args = ap.parse_args()
    global events
    os.makedirs(args.data_dir, exist_ok=True)
    csv_path = os.path.join(args.data_dir, args.csv) if args.csv else ""
    sink = Sink(csv_path, quiet=args.quiet)
    events = EventLog(state_path=os.path.join(args.data_dir, "state.json"),
                      csv_path=os.path.join(args.data_dir, "events.csv"))
    run_file(args.path, sink) if args.mode == "file" else run_mqtt(args, sink)

if __name__ == "__main__":
    main()
