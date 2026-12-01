"""
mqtt_packet.py
Bina (encode) dan parse (decode) pakej MQTT 3.1.1 secara manual.
Tiada library luar - hanya `struct` dan `socket` dari Python standard library.

Rujukan: OASIS MQTT Version 3.1.1 (http://docs.oasis-open.org/mqtt/mqtt/v3.1.1/)

Format asas setiap pakej:
    +-----------------+------------------+----------------------+
    | Fixed header    | Remaining Length | Variable header +    |
    | (1 byte)        | (1-4 byte)       | Payload              |
    | type(4) flags(4)|                  |                      |
    +-----------------+------------------+----------------------+
"""
import struct

# ---- Jenis pakej (4 bit atas pada byte pertama) ----
CONNECT, CONNACK, PUBLISH, PUBACK = 1, 2, 3, 4
SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK = 8, 9, 10, 11
PINGREQ, PINGRESP, DISCONNECT = 12, 13, 14

NAMES = {
    CONNECT: "CONNECT", CONNACK: "CONNACK", PUBLISH: "PUBLISH", PUBACK: "PUBACK",
    SUBSCRIBE: "SUBSCRIBE", SUBACK: "SUBACK", UNSUBSCRIBE: "UNSUBSCRIBE",
    UNSUBACK: "UNSUBACK", PINGREQ: "PINGREQ", PINGRESP: "PINGRESP",
    DISCONNECT: "DISCONNECT",
}

CONNACK_ERRORS = {
    1: "protokol tidak diterima",
    2: "client id ditolak",
    3: "server tidak tersedia",
    4: "username/password salah",
    5: "tidak dibenarkan",
}


# =====================================================================
# Fungsi asas (helper)
# =====================================================================
def encode_remaining_length(n):
    """Encode Remaining Length (variable length, 1-4 byte, 7 bit setiap byte)."""
    if n > 268435455:
        raise ValueError("pakej terlalu besar")
    out = bytearray()
    while True:
        byte = n % 128
        n //= 128
        if n > 0:
            byte |= 0x80          # bit ke-8 = ada byte seterusnya
        out.append(byte)
        if n == 0:
            break
    return bytes(out)


def encode_str(s):
    """String UTF-8 dengan awalan panjang 2 byte (big-endian)."""
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def encode_bytes(b):
    return struct.pack("!H", len(b)) + b


def decode_str(data, off):
    (length,) = struct.unpack_from("!H", data, off)
    off += 2
    return data[off:off + length].decode("utf-8"), off + length


def decode_bytes(data, off):
    (length,) = struct.unpack_from("!H", data, off)
    off += 2
    return data[off:off + length], off + length


def read_exact(sock, n):
    """Baca tepat n byte dari socket (TCP boleh hantar sebahagian sahaja)."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("sambungan ditutup oleh pihak sana")
        buf.extend(chunk)
    return bytes(buf)


def read_packet(sock):
    """Baca SATU pakej MQTT penuh. Return (jenis, flags, body)."""
    first = read_exact(sock, 1)[0]
    multiplier, length = 1, 0
    while True:                                  # decode Remaining Length
        enc = read_exact(sock, 1)[0]
        length += (enc & 0x7F) * multiplier
        if not enc & 0x80:
            break
        multiplier *= 128
        if multiplier > 128 ** 3:
            raise ValueError("Remaining Length tidak sah")
    body = read_exact(sock, length) if length else b""
    return first >> 4, first & 0x0F, body


def build_packet(ptype, flags, body=b""):
    """Fixed header + Remaining Length + body."""
    return bytes([(ptype << 4) | (flags & 0x0F)]) + encode_remaining_length(len(body)) + body


# =====================================================================
# CONNECT / CONNACK
# =====================================================================
def build_connect(client_id, keepalive=60, clean=True, username=None,
                  password=None, will=None):
    """will = {"topic": str, "payload": bytes, "qos": int, "retain": bool}"""
    flags = 0x02 if clean else 0x00
    payload = encode_str(client_id)
    if will:
        flags |= 0x04 | (will.get("qos", 0) << 3)
        if will.get("retain"):
            flags |= 0x20
        payload += encode_str(will["topic"]) + encode_bytes(will["payload"])
    if username is not None:
        flags |= 0x80
        payload += encode_str(username)
        if password is not None:
            flags |= 0x40
            payload += encode_bytes(password.encode("utf-8"))
    # Variable header: nama protokol "MQTT", level 4 (=3.1.1), connect flags, keepalive
    vh = encode_str("MQTT") + bytes([4, flags]) + struct.pack("!H", keepalive)
    return build_packet(CONNECT, 0, vh + payload)


def parse_connect(body):
    proto, off = decode_str(body, 0)
    level, flags = body[off], body[off + 1]
    (keepalive,) = struct.unpack_from("!H", body, off + 2)
    off += 4
    client_id, off = decode_str(body, off)
    info = {"protocol": proto, "level": level, "keepalive": keepalive,
            "clean": bool(flags & 0x02), "client_id": client_id,
            "will": None, "username": None, "password": None}
    if flags & 0x04:
        wtopic, off = decode_str(body, off)
        wpayload, off = decode_bytes(body, off)
        info["will"] = {"topic": wtopic, "payload": wpayload,
                        "qos": (flags >> 3) & 0x03, "retain": bool(flags & 0x20)}
    if flags & 0x80:
        info["username"], off = decode_str(body, off)
    if flags & 0x40:
        pw, off = decode_bytes(body, off)
        info["password"] = pw.decode("utf-8", errors="replace")
    return info


def build_connack(session_present, return_code):
    return build_packet(CONNACK, 0, bytes([1 if session_present else 0, return_code]))


def parse_connack(body):
    return bool(body[0] & 1), body[1]


# =====================================================================
# PUBLISH / PUBACK
# =====================================================================
def build_publish(topic, payload, qos=0, retain=False, dup=False, packet_id=None):
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    flags = (8 if dup else 0) | (qos << 1) | (1 if retain else 0)
    body = encode_str(topic)
    if qos > 0:
        body += struct.pack("!H", packet_id)      # Packet ID hanya untuk QoS 1/2
    return build_packet(PUBLISH, flags, body + payload)


def parse_publish(flags, body):
    qos = (flags >> 1) & 0x03
    topic, off = decode_str(body, 0)
    pid = None
    if qos > 0:
        (pid,) = struct.unpack_from("!H", body, off)
        off += 2
    return {"topic": topic, "payload": body[off:], "qos": qos,
            "retain": bool(flags & 1), "dup": bool(flags & 8), "packet_id": pid}


def build_puback(packet_id):
    return build_packet(PUBACK, 0, struct.pack("!H", packet_id))


def parse_puback(body):
    return struct.unpack_from("!H", body, 0)[0]


# =====================================================================
# SUBSCRIBE / SUBACK / UNSUBSCRIBE / UNSUBACK
# =====================================================================
def build_subscribe(packet_id, topics):
    """topics = [(filter, qos), ...]   (flags SUBSCRIBE mesti 0b0010)"""
    body = struct.pack("!H", packet_id)
    for flt, qos in topics:
        body += encode_str(flt) + bytes([qos])
    return build_packet(SUBSCRIBE, 0x02, body)


def parse_subscribe(body):
    (pid,) = struct.unpack_from("!H", body, 0)
    off, topics = 2, []
    while off < len(body):
        flt, off = decode_str(body, off)
        topics.append((flt, body[off]))
        off += 1
    return pid, topics


def build_suback(packet_id, return_codes):
    return build_packet(SUBACK, 0, struct.pack("!H", packet_id) + bytes(return_codes))


def parse_suback(body):
    (pid,) = struct.unpack_from("!H", body, 0)
    return pid, list(body[2:])


def build_unsubscribe(packet_id, filters):
    body = struct.pack("!H", packet_id)
    for flt in filters:
        body += encode_str(flt)
    return build_packet(UNSUBSCRIBE, 0x02, body)


def parse_unsubscribe(body):
    (pid,) = struct.unpack_from("!H", body, 0)
    off, filters = 2, []
    while off < len(body):
        flt, off = decode_str(body, off)
        filters.append(flt)
    return pid, filters


def build_unsuback(packet_id):
    return build_packet(UNSUBACK, 0, struct.pack("!H", packet_id))


# =====================================================================
# PINGREQ / PINGRESP / DISCONNECT (tiada body)
# =====================================================================
PINGREQ_PACKET = build_packet(PINGREQ, 0)
PINGRESP_PACKET = build_packet(PINGRESP, 0)
DISCONNECT_PACKET = build_packet(DISCONNECT, 0)


# =====================================================================
# Topic filter & wildcard
# =====================================================================
def valid_filter(flt):
    """'#' mesti level terakhir sahaja; '+' mesti berdiri sendiri dalam satu level."""
    if not flt:
        return False
    levels = flt.split("/")
    for i, lvl in enumerate(levels):
        if "#" in lvl and (lvl != "#" or i != len(levels) - 1):
            return False
        if "+" in lvl and lvl != "+":
            return False
    return True


def topic_matches(flt, topic):
    """'+' = satu level, '#' = semua level selepasnya."""
    f, t = flt.split("/"), topic.split("/")
    for i, lvl in enumerate(f):
        if lvl == "#":
            return True
        if i >= len(t):
            return False
        if lvl != "+" and lvl != t[i]:
            return False
    return len(f) == len(t)
