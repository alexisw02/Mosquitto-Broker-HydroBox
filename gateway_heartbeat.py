#!/usr/bin/env python3
import os, time, json, paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST","127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT","1883"))
MQTT_USER = os.getenv("MQTT_USER","")
MQTT_PASS = os.getenv("MQTT_PASS","")
BASE      = os.getenv("MQTT_BASE","hydrobox")

TOP_STATUS = f"{BASE}/gateway/status"
TOP_HB     = f"{BASE}/gateway/heartbeat"

client = mqtt.Client(client_id="hydrobox-gateway", clean_session=True)
client.will_set(TOP_STATUS, "offline", qos=1, retain=True)
if MQTT_USER:
    client.username_pw_set(MQTT_USER, MQTT_PASS)

client.connect(MQTT_HOST, MQTT_PORT, 30)
client.loop_start()
client.publish(TOP_STATUS, "online", qos=1, retain=True)

try:
    while True:
        client.publish(TOP_HB, json.dumps({"ts": int(time.time())}), qos=0, retain=False)
        time.sleep(30)
except KeyboardInterrupt:
    pass
finally:
    client.publish(TOP_STATUS, "offline", qos=1, retain=True)
    client.loop_stop()
    client.disconnect()
