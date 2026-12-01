#!/usr/bin/env python3
"""
broker.py - Broker (server) MQTT 3.1.1 buatan sendiri.

Ciri asas    : CONNECT/CONNACK, PUBLISH (QoS 0 & 1), SUBSCRIBE/SUBACK,
               UNSUBSCRIBE/UNSUBACK, PINGREQ/PINGRESP, DISCONNECT
Ciri tambahan: multi-client (1 thread setiap client), wildcard + dan #,
               retained message, Last Will & Testament, username/password,
               keep-alive timeout, takeover client id, log hex (-v)

Guna:  python3 broker.py                      (port 1883)
       python3 broker.py --port 1884 --user ali:abc123 -v
"""
import argparse
import logging
import socket
import struct
import threading
import uuid

from mqtt_packet import *   # noqa: F401,F403  (semua fungsi bina/parse)

log = logging.getLogger("broker")


class Session:
    """Mewakili SATU client yang sedang bersambung."""

    def __init__(self, sock, addr):
        self.sock, self.addr = sock, addr
        self.client_id = None
        self.subs = {}               # topic filter -> QoS yang diluluskan
        self.will = None
        self.clean_exit = False      # True jika client hantar DISCONNECT
        self._send_lock = threading.Lock()   # elak 2 thread tulis serentak
        self._pid_lock = threading.Lock()
        self._pid = 0

    def send(self, data):
        try:
            with self._send_lock:
                self.sock.sendall(data)
            return True
        except OSError:
            return False

    def next_pid(self):
        with self._pid_lock:
            self._pid = self._pid % 65535 + 1
            return self._pid


class Broker:
    def __init__(self, host, port, users=None):
        self.host, self.port, self.users = host, port, users or {}
        self.sessions = {}           # client_id -> Session
        self.retained = {}           # topic -> (payload, qos)
        self.lock = threading.RLock()  # lindungi sessions & retained
        self.n_pub = 0

    # ------------------------------------------------------------------
    def serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(50)
        log.info("Broker MQTT mendengar pada %s:%d  (auth: %s)", self.host, self.port,
                 "ON" if self.users else "OFF")
        try:
            while True:
                conn, addr = srv.accept()
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                # MULTI-CLIENT: setiap sambungan dikendalikan thread sendiri
                threading.Thread(target=self.handle, args=(conn, addr),
                                 name=f"conn-{addr[1]}", daemon=True).start()
        except KeyboardInterrupt:
            log.info("Broker berhenti. Client aktif: %d, jumlah PUBLISH: %d",
                     len(self.sessions), self.n_pub)
        finally:
            srv.close()

    # ------------------------------------------------------------------
    def handle(self, sock, addr):
        sess = Session(sock, addr)
        try:
            if self.do_connect(sess):
                self.loop(sess)
        except socket.timeout:
            log.warning("[%s] keep-alive tamat - sambungan diputuskan", sess.client_id or addr)
        except (OSError, ValueError, struct.error, IndexError) as e:
            log.info("[%s] sambungan terputus: %s", sess.client_id or addr, e)
        finally:
            self.cleanup(sess)

    def do_connect(self, sess):
        sess.sock.settimeout(10)     # client mesti hantar CONNECT dalam 10 saat
        ptype, flags, body = read_packet(sess.sock)
        self.debug("RX", sess, ptype, flags, body)
        if ptype != CONNECT:
            log.warning("%s: pakej pertama bukan CONNECT", sess.addr)
            return False
        info = parse_connect(body)
        if info["protocol"] != "MQTT" or info["level"] != 4:
            sess.send(build_connack(False, 1))
            return False
        if self.users and self.users.get(info["username"]) != info["password"]:
            log.warning("%s: login gagal (user=%r)", sess.addr, info["username"])
            sess.send(build_connack(False, 4))
            return False

        sess.client_id = info["client_id"] or "auto-" + uuid.uuid4().hex[:8]
        sess.will = info["will"]
        with self.lock:
            old = self.sessions.get(sess.client_id)
            self.sessions[sess.client_id] = sess
        if old:                      # client id sama -> tendang sambungan lama
            log.info("[%s] sambungan lama ditendang (takeover)", sess.client_id)
            old.will = None
            try:
                old.sock.close()
            except OSError:
                pass
        sess.send(build_connack(False, 0))
        ka = info["keepalive"]
        sess.sock.settimeout(ka * 1.5 if ka else None)   # peraturan 1.5x keep-alive
        log.info("[%s] CONNECT dari %s:%d (keepalive=%ds, will=%s)", sess.client_id,
                 sess.addr[0], sess.addr[1], ka, sess.will["topic"] if sess.will else "-")
        return True

    def loop(self, sess):
        while True:
            ptype, flags, body = read_packet(sess.sock)
            self.debug("RX", sess, ptype, flags, body)
            if ptype == PUBLISH:
                self.on_publish(sess, flags, body)
            elif ptype == SUBSCRIBE:
                self.on_subscribe(sess, body)
            elif ptype == UNSUBSCRIBE:
                pid, filters = parse_unsubscribe(body)
                for f in filters:
                    sess.subs.pop(f, None)
                sess.send(build_unsuback(pid))
                log.info("[%s] UNSUBSCRIBE %s", sess.client_id, filters)
            elif ptype == PINGREQ:
                sess.send(PINGRESP_PACKET)
            elif ptype == PUBACK:
                pass                 # ack untuk mesej QoS 1 yang kita hantar
            elif ptype == DISCONNECT:
                sess.clean_exit = True
                log.info("[%s] DISCONNECT (bersih)", sess.client_id)
                return
            else:
                raise ValueError(f"pakej tidak disokong: {NAMES.get(ptype, ptype)}")

    # ------------------------------------------------------------------
    def on_publish(self, sess, flags, body):
        m = parse_publish(flags, body)
        if m["qos"] == 2:
            raise ValueError("QoS 2 tidak disokong")
        if "+" in m["topic"] or "#" in m["topic"]:
            raise ValueError("topic PUBLISH tidak boleh ada wildcard")
        if m["qos"] == 1:
            sess.send(build_puback(m["packet_id"]))
        log.info("[%s] PUBLISH %s = %s (qos=%d%s)", sess.client_id, m["topic"],
                 m["payload"][:60], m["qos"], ", retain" if m["retain"] else "")
        self.route(m["topic"], m["payload"], m["qos"], m["retain"])

    def route(self, topic, payload, qos, retain):
        """Simpan retained (jika perlu) dan hantar kepada semua subscriber yang padan."""
        self.n_pub += 1
        if retain:
            with self.lock:
                if payload:
                    self.retained[topic] = (payload, qos)
                else:
                    self.retained.pop(topic, None)   # payload kosong = padam retained
        with self.lock:
            targets = list(self.sessions.values())
        for s in targets:
            granted = [q for f, q in list(s.subs.items()) if topic_matches(f, topic)]
            if granted:              # satu salinan sahaja walaupun beberapa filter padan
                self.deliver(s, topic, payload, min(qos, max(granted)), False)

    def deliver(self, sess, topic, payload, qos, retain):
        pid = sess.next_pid() if qos > 0 else None
        sess.send(build_publish(topic, payload, qos=qos, retain=retain, packet_id=pid))

    def on_subscribe(self, sess, body):
        pid, topics = parse_subscribe(body)
        codes, ok = [], []
        for flt, qos in topics:
            if valid_filter(flt):
                g = min(qos, 1)      # kita hanya sokong sehingga QoS 1
                sess.subs[flt] = g
                codes.append(g)
                ok.append((flt, g))
            else:
                codes.append(0x80)   # 0x80 = gagal
        sess.send(build_suback(pid, codes))
        log.info("[%s] SUBSCRIBE %s", sess.client_id, topics)
        with self.lock:
            retained = list(self.retained.items())
        for flt, g in ok:            # hantar mesej retained yang padan
            for topic, (payload, rq) in retained:
                if topic_matches(flt, topic):
                    self.deliver(sess, topic, payload, min(rq, g), True)

    # ------------------------------------------------------------------
    def cleanup(self, sess):
        with self.lock:
            if sess.client_id and self.sessions.get(sess.client_id) is sess:
                del self.sessions[sess.client_id]
        try:
            sess.sock.close()
        except OSError:
            pass
        if sess.client_id and not sess.clean_exit and sess.will:
            w = sess.will            # LAST WILL: sambungan putus tanpa DISCONNECT
            log.info("[%s] putus tanpa DISCONNECT -> hantar Last Will ke %s",
                     sess.client_id, w["topic"])
            self.route(w["topic"], w["payload"], w["qos"], w["retain"])

    def debug(self, direction, sess, ptype, flags, body):
        if log.isEnabledFor(logging.DEBUG):
            raw = build_packet(ptype, flags, body)
            log.debug("%s [%s] %-11s %s", direction, sess.client_id or sess.addr,
                      NAMES.get(ptype, ptype), raw.hex(" "))


def main():
    ap = argparse.ArgumentParser(description="Broker MQTT 3.1.1 buatan sendiri")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--user", action="append", default=[], metavar="NAMA:PASS",
                    help="aktifkan auth; boleh diulang untuk beberapa user")
    ap.add_argument("-v", "--verbose", action="store_true", help="papar hex setiap pakej")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s [%(threadName)s] %(message)s", datefmt="%H:%M:%S")
    users = dict(u.split(":", 1) for u in args.user)
    Broker(args.host, args.port, users).serve()


if __name__ == "__main__":
    main()
