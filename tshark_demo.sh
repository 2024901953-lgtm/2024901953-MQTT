#!/bin/bash
PCAP=/tmp/mqtt.pcap

if [ "$1" = "jadual" ]; then
  tshark -r "$PCAP" \
    -Y "mqtt.msgtype == 1 || mqtt.msgtype == 8 || mqtt.msgtype == 3" \
    -T fields -e frame.number -e ip.src -e ip.dst -e mqtt.msgtype -e mqtt.topic \
    -E header=y -E separator=" | " | head -15

elif [ "$1" = "bedah" ]; then
  N=$(tshark -r "$PCAP" -Y 'mqtt.msgtype == 3 && mqtt.topic == "rumah/bilik/suhu"' \
      -T fields -e frame.number | head -1)
  echo "Pakej PUBLISH sensor bilik: nombor $N"
  tshark -r "$PCAP" -Y "frame.number == $N" -O mqtt -x

else
  echo "Guna: bash tshark_demo.sh jadual   atau   bash tshark_demo.sh bedah"
fi
