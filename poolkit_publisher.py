#!/usr/bin/env python3
import os, sys, time, binascii, json, re
import paho.mqtt.client as mqtt
import serial

# ==== Config por entorno ====
MQTT_HOST = os.getenv("MQTT_HOST","127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT","1883"))

# 🔐 Usa las mismas credenciales que tus mosquitto_sub
MQTT_USER = "hydrobox"
MQTT_PASS = "fokinpipol123"

MQTT_BASE = os.getenv("MQTT_BASE","hydrobox")


# 👉 Ajusta este puerto al del PoolKit (normalmente /dev/ttyUSB0)
SER_DEV_PK   = os.getenv("SER_DEV_PK","/dev/ttyUSB0")
SER_BAUD_PK  = int(os.getenv("SER_BAUD_PK","9600"))

TOP_STATUS   = f"{MQTT_BASE}/publisher_poolkit/status"
TOP_DEBUG    = f"{MQTT_BASE}/debug/poolkit"
TOP_RAW      = f"{MQTT_BASE}/debug/poolkit_raw"
TOP_RAWHEX   = f"{MQTT_BASE}/debug/poolkit_raw_hex"
TOP_JSON     = f"{MQTT_BASE}/sensors/json"

def now_str():
    return time.strftime("%Y-%m-%d %H:%M:%S")

def safe_publish(client, topic, payload, qos=0, retain=False):
    try:
        client.publish(topic, payload, qos=qos, retain=retain)
    except Exception as e:
        print(f"[POOLKIT PUB ERR] {e}", flush=True)

def log(client, msg):
    print(msg, flush=True)
    safe_publish(client, TOP_DEBUG, msg)

def normalize_and_parse_poolkit(line: str):
    """
    Intenta interpretar la línea del PoolKit y devolver un dict con:
      ph, orp, temp_agua, us_cm

    Soporta:
      - JSON {"pH":6.3,"ORP":650,"T":23.5,"nivel":35}
      - K:V o K=V separados por ; , espacios (PH:6.3 ORP:650 ...)
      - CSV tipo: ph,orp,temp_agua[,us_cm]
    """
    line = line.strip()
    d = {}
    if not line:
        return d

    up = line.upper()
    if up.startswith("OK:") or up.startswith("ERR:"):
        return d

    # JSON
    if line.startswith("{") and line.endswith("}"):
        try:
            raw = json.loads(line)
            mapping = {
                "ph": "ph",
                "orp": "orp",
                "ce": "orp",
                "temp_agua":"temp_agua","t_agua":"temp_agua","tagua":"temp_agua","tempagua":"temp_agua",
                "tempwater":"temp_agua","temp_agua_c":"temp_agua","t":"temp_agua",
                "us_cm":"us_cm","ultrasonico":"us_cm","nivel":"us_cm","nivel_cm":"us_cm",
                "distancia":"us_cm","distance_cm":"us_cm"
            }
            for k,v in raw.items():
                k2 = k.strip().lower()
                if k2 in mapping:
                    try:
                        d[mapping[k2]] = float(v)
                    except:
                        pass
            return d
        except:
            pass

    # K:V o K=V
    if (":" in line) or ("=" in line):
        parts = re.split(r"[;,\s]+", line)
        for part in parts:
            if not part or (":" not in part and "=" not in part):
                continue
            k,v = part.split(":",1) if ":" in part else part.split("=",1)
            k = k.strip().lower()
            v = v.strip()
            if   k in ("ph",):
                key = "ph"
            elif k in ("orp","ce"):
                key = "orp"
            elif k in ("temp_agua","t_agua","tagua","tempagua","tempwater","temp_agua_c","t","temp"):
                key = "temp_agua"
            elif k in ("us_cm","ultrasonico","nivel","nivel_cm","distancia","distance_cm"):
                key = "us_cm"
            else:
                continue
            try:
                d[key] = float(v)
            except:
                pass
        return d

    # CSV
    if "," in line:
        vals = [x.strip() for x in line.split(",")]
        try:
            if len(vals) >= 3:
                d["ph"]        = float(vals[0])
                d["orp"]       = float(vals[1])
                d["temp_agua"] = float(vals[2])
            if len(vals) >= 4:
                d["us_cm"]     = float(vals[3])
        except:
            pass

    return d

def main():
    client = mqtt.Client()
    if MQTT_USER:
        client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.will_set(TOP_STATUS, "offline", qos=1, retain=True)

    def on_connect(c, u, f, rc):
        log(c, f"[{now_str()}] MQTT PoolKit conectado rc={rc}")
        safe_publish(c, TOP_STATUS, "online", qos=1, retain=True)

    client.on_connect = on_connect
    client.connect(MQTT_HOST, MQTT_PORT, 30)
    client.loop_start()

    # Abrir serial del PoolKit
    try:
        ser = serial.Serial(SER_DEV_PK, SER_BAUD_PK, timeout=1)
    except Exception as e:
        log(client, f"[{now_str()}] ERROR abriendo {SER_DEV_PK} @ {SER_BAUD_PK}: {e}")
        time.sleep(2)
        safe_publish(client, TOP_STATUS, "offline", qos=1, retain=True)
        client.loop_stop()
        sys.exit(1)

    log(client, f"[{now_str()}] Serial PoolKit abierto {SER_DEV_PK} @ {SER_BAUD_PK}")

    try:
        while True:
            raw = ser.readline()
            if not raw:
                continue

            try:
                safe_publish(client, TOP_RAWHEX, binascii.hexlify(raw).decode())
            except:
                pass

            try:
                line = raw.decode("utf-8", errors="replace").strip()
            except:
                line = ""

            safe_publish(client, TOP_RAW, line if line else "(empty)")

            if not line:
                continue

            data = normalize_and_parse_poolkit(line)
            if not data:
                continue

            payload = {"ts": int(time.time())}
            for k in ("ph","orp","temp_agua","us_cm"):
                if k in data:
                    payload[k] = data[k]

            # Solo publicamos si hay al menos un sensor de agua
            if len(payload) > 1:
                safe_publish(client, TOP_JSON, json.dumps(payload), qos=1)

    except KeyboardInterrupt:
        pass
    finally:
        try:
            ser.close()
        except:
            pass
        safe_publish(client, TOP_STATUS, "offline", qos=1, retain=True)
        client.loop_stop()

if __name__ == "__main__":
    main()
