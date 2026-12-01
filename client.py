#!/usr/bin/env python3
"""
client.py - Client MQTT 3.1.1 buatan sendiri (guna socket + mqtt_packet.py).

Mod:
  sub     melanggan topik dan papar mesej
  pub     hantar satu mesej
  sensor  simulasi sensor (suhu, kelembapan, beban CPU) - TANPA hardware

Contoh:
  python3 client.py sub -t "rumah/#"
  python3 client.py pub -t rumah/bilik/lampu -m ON -r
  python3 client.py sensor --room bilik --interval 2
"""
import argparse
import json
import os
import random
import socket
import struct
import sys
import threading
import time

from mqtt_packet import *   # noqa: F401,F403


class MQTTClient:
    def __init__(self, host="127.0.0.1", port=1883, client_id=None, username=None,
                 password=None, keepalive=30, will=None, verbose=False):
        self.host, self.port = host, port
        self.client_id = client_id or "py-" + os.urandom(3).hex()
        self.username, self.password = username, password
        self.keepalive, self.will, self.verbose = keepalive, will, verbose
        self.on_message = None               # callback(topic, payload, retained)
        self.connected = False
        self.closed = threading.Event()
        self._send_lock = threading.Lock()
        self._pid = 0
        self._pending = {}                   # packet_id -> Event (tunggu ACK)
        self._results = {}

    # -------------------------------------------------------------
    def connect(self):
        self.sock = socket.create_connection((self.host, self.port), timeout=5)
        self._send(build_connect(self.client_id, self.keepalive, True,
                                 self.username, self.password, self.will))
        ptype, flags, body = read_packet(self.sock)
        self._debug("RX", build_packet(ptype, flags, body))
        if ptype != CONNACK:
            raise ConnectionError("balasan bukan CONNACK")
        _, rc = parse_connack(body)
        if rc != 0:
            raise ConnectionRefusedError(CONNACK_ERRORS.get(rc, f"kod {rc}"))
        self.sock.settimeout(None)
        self.connected = True
        threading.Thread(target=self._reader, daemon=True).start()
        if self.keepalive:
            threading.Thread(target=self._pinger, daemon=True).start()

    def publish(self, topic, payload, qos=0, retain=False):
        if qos == 0:
            self._send(build_publish(topic, payload, 0, retain))
            return
        pid = self._next_pid()
        ev = self._pending[pid] = threading.Event()
        self._send(build_publish(topic, payload, qos, retain, packet_id=pid))
        if not ev.wait(5):                   # tunggu PUBACK
            raise TimeoutError("PUBACK tidak diterima")

    def subscribe(self, topics, qos=0):
        pid = self._next_pid()
        ev = self._pending[pid] = threading.Event()
        self._send(build_subscribe(pid, [(t, qos) for t in topics]))
        if not ev.wait(5):
            raise TimeoutError("SUBACK tidak diterima")
        return self._results.pop(pid)

    def disconnect(self):
        if self.connected:
            try:
                self._send(DISCONNECT_PACKET)
            except OSError:
                pass
        self.connected = False
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()

    # -------------------------------------------------------------
    def _send(self, data):
        self._debug("TX", data)
        with self._send_lock:
            self.sock.sendall(data)

    def _next_pid(self):
        self._pid = self._pid % 65535 + 1
        return self._pid

    def _debug(self, d, raw):
        if self.verbose:
            print(f"  {d} {NAMES.get(raw[0] >> 4, '?'):<11} {raw.hex(' ')}", flush=True)

    def _reader(self):
        """Thread latar: baca semua pakej yang masuk dari broker."""
        try:
            while self.connected:
                ptype, flags, body = read_packet(self.sock)
                self._debug("RX", build_packet(ptype, flags, body))
                if ptype == PUBLISH:
                    m = parse_publish(flags, body)
                    if m["qos"] == 1:
                        self._send(build_puback(m["packet_id"]))
                    if self.on_message:
                        self.on_message(m["topic"], m["payload"], m["retain"])
                elif ptype == SUBACK:
                    pid, codes = parse_suback(body)
                    self._results[pid] = codes
                    self._pending.pop(pid).set()
                elif ptype == PUBACK:
                    ev = self._pending.pop(parse_puback(body), None)
                    if ev:
                        ev.set()
                # PINGRESP: tiada tindakan diperlukan
        except (OSError, ValueError, struct.error):
            pass
        finally:
            self.connected = False
            self.closed.set()

    def _pinger(self):
        """Hantar PINGREQ setiap keepalive/2 saat supaya broker tahu kita masih hidup."""
        while not self.closed.wait(self.keepalive / 2):
            try:
                self._send(PINGREQ_PACKET)
            except OSError:
                break


# =====================================================================
# CLI
# =====================================================================
def make_client(args, **kw):
    c = MQTTClient(args.host, args.port, username=args.username,
                   password=args.password, verbose=args.verbose, **kw)
    try:
        c.connect()
    except (OSError, ConnectionError) as e:
        sys.exit(f"Gagal sambung ke {args.host}:{args.port} -> {e}")
    return c


def cmd_sub(args):
    c = make_client(args, client_id=args.client_id)

    def show(topic, payload, retained):
        tag = " (retained)" if retained else ""
        print(f"{time.strftime('%H:%M:%S')}  {topic} = {payload.decode(errors='replace')}{tag}",
              flush=True)

    c.on_message = show
    codes = c.subscribe(args.topic, args.qos)
    print(f"Melanggan {args.topic}  (kod SUBACK: {codes}). Tekan Ctrl+C untuk keluar.")
    try:
        while c.connected:
            time.sleep(0.3)
        print("Sambungan dengan broker terputus.")
    except KeyboardInterrupt:
        pass
    c.disconnect()


def cmd_pub(args):
    c = make_client(args, client_id=args.client_id)
    c.publish(args.topic, args.message.encode(), args.qos, args.retain)
    print(f"Dihantar: {args.topic} = {args.message} (qos={args.qos}, retain={args.retain})")
    c.disconnect()


def cmd_sensor(args):
    status = f"rumah/{args.room}/status"
    will = {"topic": status, "payload": b"offline", "qos": 0, "retain": True}
    c = make_client(args, client_id=args.client_id or f"sensor-{args.room}", will=will)
    c.publish(status, b"online", retain=True)
    print(f"Sensor '{args.room}' aktif. Hantar setiap {args.interval}s. Ctrl+C untuk berhenti.")
    temp, hum, n = 28.0, 70.0, 0
    try:
        while c.connected and (args.count == 0 or n < args.count):
            temp = round(min(40, max(20, temp + random.uniform(-0.4, 0.4))), 1)
            hum = round(min(95, max(40, hum + random.uniform(-1.0, 1.0))), 1)
            load = round(os.getloadavg()[0], 2)         # data sebenar PC (Linux)
            base = f"rumah/{args.room}"
            for name, val in (("suhu", temp), ("kelembapan", hum), ("beban_cpu", load)):
                c.publish(f"{base}/{name}", str(val).encode(), qos=args.qos)
            print(f"{time.strftime('%H:%M:%S')}  suhu={temp}C  kelembapan={hum}%  cpu_load={load}")
            n += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    if c.connected:
        c.publish(status, b"offline", retain=True)      # DISCONNECT bersih tak picu Will
        c.disconnect()


def main():
    ap = argparse.ArgumentParser(description="Client MQTT 3.1.1 buatan sendiri")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p):
        p.add_argument("-H", "--host", default="127.0.0.1")
        p.add_argument("-p", "--port", type=int, default=1883)
        p.add_argument("-i", "--client-id", default=None)
        p.add_argument("-u", "--username")
        p.add_argument("-P", "--password")
        p.add_argument("-q", "--qos", type=int, choices=[0, 1], default=0)
        p.add_argument("-v", "--verbose", action="store_true", help="papar hex pakej")

    s = sub.add_parser("sub", help="langgan topik")
    common(s)
    s.add_argument("-t", "--topic", action="append", required=True)
    s.set_defaults(fn=cmd_sub)

    s = sub.add_parser("pub", help="hantar satu mesej")
    common(s)
    s.add_argument("-t", "--topic", required=True)
    s.add_argument("-m", "--message", required=True)
    s.add_argument("-r", "--retain", action="store_true")
    s.set_defaults(fn=cmd_pub)

    s = sub.add_parser("sensor", help="simulasi sensor")
    common(s)
    s.add_argument("--room", default="bilik")
    s.add_argument("--interval", type=float, default=2.0)
    s.add_argument("--count", type=int, default=0, help="0 = tanpa had")
    s.set_defaults(fn=cmd_sensor)

    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
