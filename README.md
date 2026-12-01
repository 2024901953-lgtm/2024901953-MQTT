# MQTT 3.1.1 Broker & Client (Python, tanpa library luar)

Projek ITT440 - Network Programming. Broker dan client ditulis sendiri guna `socket`;
pakej MQTT dibina/diparse secara manual dalam `mqtt_packet.py`.

| Fail | Fungsi |
|------|--------|
| `mqtt_packet.py` | Bina & parse pakej: CONNECT, CONNACK, PUBLISH, PUBACK, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PINGREQ/RESP, DISCONNECT + padanan wildcard |
| `broker.py` | Server multi-thread (1 thread / client) |
| `client.py` | Client: mod `sub`, `pub`, `sensor` (simulasi) |

Ciri tambahan: multi-client threading, wildcard `+` `#`, retained message, Last Will & Testament,
username/password, QoS 1, keep-alive timeout, client-id takeover, log hex (`-v`).

## Keperluan
Ubuntu + Python 3.8 atau ke atas (`python3 --version`). Tiada `pip install` diperlukan.

## Langkah guna (buka beberapa terminal, semua dalam folder projek)

**Terminal 1 - Broker**
```bash
python3 broker.py -v
```
(Jika port 1883 dah dipakai Mosquitto: `sudo systemctl stop mosquitto`, atau guna `--port 1884` di semua terminal.)

**Terminal 2 - Subscriber A (semua data rumah)**
```bash
python3 client.py sub -t "rumah/#"
```

**Terminal 3 - Subscriber B (hanya suhu semua bilik, QoS 1)**
```bash
python3 client.py sub -t "rumah/+/suhu" -q 1
```

**Terminal 4 - Sensor simulasi bilik**
```bash
python3 client.py sensor --room bilik --interval 2
```

**Terminal 5 - Sensor kedua (bukti multi-client)**
```bash
python3 client.py sensor --room dapur --interval 3
```

### Demo ciri tambahan
- **Retained**: `python3 client.py pub -t rumah/dapur/lampu -m ON -r`, kemudian buka subscriber baru
  `python3 client.py sub -t "rumah/dapur/#"` - terus dapat `ON (retained)`.
- **Last Will**: bunuh sensor secara kasar `kill -9 $(pgrep -f "room dapur")`. Broker akan
  hantar `rumah/dapur/status = offline` kepada subscriber. (Ctrl+C = DISCONNECT bersih, Will tak dihantar.)
- **Authentication**:
  `python3 broker.py --user ali:abc123`, lalu
  `python3 client.py pub -t a/b -m hi -u ali -P abc123` (betul) dan `-P salah` (ditolak).
- **QoS 1**: `python3 client.py pub -t test/qos -m hello -q 1`
- **Hex pakej**: tambah `-v` pada client untuk lihat bait mentah setiap pakej.

## Bukti protokol sah (Wireshark)
```bash
sudo apt install wireshark mosquitto-clients
sudo wireshark -k -i lo -f "tcp port 1883"      # display filter: mqtt
```
Uji kompatibiliti broker dengan client standard:
```bash
mosquitto_sub -h 127.0.0.1 -t "rumah/#" -v
mosquitto_pub -h 127.0.0.1 -t rumah/uji -m "dari mosquitto"
```

## Had (jelas dalam video)
QoS 2 tidak disokong; QoS 1 tiada retransmission; tiada persistent session; satu broker sahaja (tiada bridging).

## Rujukan
- OASIS, *MQTT Version 3.1.1* (docs.oasis-open.org/mqtt/mqtt/v3.1.1)
- Wikipedia: List of TCP and UDP port numbers (port 1883)
