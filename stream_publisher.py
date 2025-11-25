#!/usr/bin/env python3
import os, sys, time, binascii, json, threading, re
import paho.mqtt.client as mqtt
import serial

# ==== Config por entorno ====
MQTT_HOST = os.getenv("MQTT_HOST","127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT","1883"))

# 🔐 Usa las mismas credenciales que tus mosquitto_sub
MQTT_USER = "hydrobox"
MQTT_PASS = "fokinpipol123"

MQTT_BASE = os.getenv("MQTT_BASE","hydrobox")

SER_DEV   = os.getenv("SER_DEV","/dev/ttyACM0")
SER_BAUD  = int(os.getenv("SER_BAUD","9600"))

# Reintentos de lectura:
# ahora solo re-afirmamos SENS_ON si pasa tiempo sin datos
FALLBACK_CMDS    = ["SENS_ON"]
FALLBACK_AFTER_S = 10.0
HEARTBEAT_EVERY  = 5.0

# ==== Tópicos ====
TOP_STATUS = f"{MQTT_BASE}/publisher/status"
TOP_DEBUG  = f"{MQTT_BASE}/debug/publisher"
TOP_RAW    = f"{MQTT_BASE}/debug/raw"
TOP_RAWHEX = f"{MQTT_BASE}/debug/raw_hex"
TOP_JSON   = f"{MQTT_BASE}/sensors/json"

def now_str():
    return time.strftime("%Y-%m-%d %H:%M:%S")

def safe_publish(client, topic, payload, qos=0, retain=False):
    try:
        client.publish(topic, payload, qos=qos, retain=retain)
    except Exception as e:
        print(f"[PUB ERR] {e}", flush=True)

def log(client, msg):
    print(msg, flush=True)
    safe_publish(client, TOP_DEBUG, msg)

def normalize_and_parse(line: str):
    """
    Intenta interpretar la línea del Arduino y devolver un dict con:
      ph, orp, temp_agua, tam, hum, us_cm
    Soporta:
      - JSON {"ph":6.5,"orp":650,"temp_agua":23.4,...}
      - K:V o K=V separados por ; , espacios (HUM:xx, TEMP:yy, etc.)
      - CSV simple: ph,orp,temp_agua[,tam,hum[,us_cm]]
    """
    line = line.strip()
    d = {}
    if not line:
        return d

    up = line.upper()
    # Ignoramos acuses tipo OK:SENS_ON, OK:LEER, etc.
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
                "tempwater":"temp_agua","temp_agua_c":"temp_agua",
                "tam":"tam","temp_ambiente":"tam","temp_aire":"tam","t_amb":"tam","t_aire":"tam","temp":"tam",
                "hum":"hum","humedad":"hum","h_amb":"hum",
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

    # K:V o K=V (HUM:45.2, TEMP:24.8, etc.)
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
            elif k in ("temp_agua","t_agua","tagua","tempagua","tempwater","temp_agua_c"):
                key = "temp_agua"
            elif k in ("tam","temp_ambiente","temp_aire","t_amb","t_aire","temp"):
                key = "tam"
            elif k in ("hum","humedad","h_amb"):
                key = "hum"
            elif k in ("us_cm","ultrasonico","nivel","nivel_cm","distancia","distance_cm"):
                key = "us_cm"
            else:
                continue
            try:
                d[key] = float(v)
            except:
                # por ejemplo TEMP:ERR o HUM:TIMEOUT --> se ignora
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
            if len(vals) >= 5:
                d["tam"] = float(vals[3])
                d["hum"] = float(vals[4])
            if len(vals) >= 6:
                d["us_cm"] = float(vals[5])
        except:
            pass

    return d

def main():
    client = mqtt.Client()
    if MQTT_USER:
        client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.will_set(TOP_STATUS, "offline", qos=1, retain=True)

    def on_connect(c, u, f, rc):
        log(c, f"[{now_str()}] MQTT conectado rc={rc}")
        safe_publish(c, TOP_STATUS, "online", qos=1, retain=True)

    client.on_connect = on_connect
    client.connect(MQTT_HOST, MQTT_PORT, 30)
    client.loop_start()

    # Abrir serial
    try:
        ser = serial.Serial(SER_DEV, SER_BAUD, timeout=1)
    except Exception as e:
        log(client, f"[{now_str()}] ERROR abriendo {SER_DEV} @ {SER_BAUD}: {e}")
        time.sleep(2)
        safe_publish(client, TOP_STATUS, "offline", qos=1, retain=True)
        client.loop_stop()
        sys.exit(1)

    log(client, f"[{now_str()}] Serial abierto {SER_DEV} @ {SER_BAUD}")

    # Activar ciclo de medición ambiente en el Arduino
    try:
        ser.write(b"SENS_ON\r\n")
        ser.flush()
        log(client, f"[{now_str()}] TX->SERIAL: SENS_ON")
    except Exception as e:
        log(client, f"[{now_str()}] WARN SENS_ON: {e}")

    last_data_ok   = time.time()
    last_hb        = 0.0
    fallback_index = 0

    try:
        while True:
            now = time.time()

            # Heartbeat interno
            if now - last_hb >= HEARTBEAT_EVERY:
                log(client, f"[{now_str()}] HB: publisher vivo")
                last_hb = now

            # Si no hay datos parseables en X segundos, reafirmar SENS_ON
            if (now - last_data_ok) >= FALLBACK_AFTER_S:
                cmd = FALLBACK_CMDS[fallback_index % len(FALLBACK_CMDS)]
                fallback_index += 1
                try:
                    for suf in ["\r\n", "\n"]:
                        ser.write((cmd + suf).encode("utf-8"))
                        ser.flush()
                        log(client, f"[{now_str()}] TX->SERIAL (fallback): {cmd}")
                        time.sleep(0.05)
                except Exception as e:
                    log(client, f"[{now_str()}] ERROR fallback serial: {e}")
                last_data_ok = now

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

            data = normalize_and_parse(line)
            if not data:
                continue

            if "tam" in data and data["tam"] < -100.0:
                del data["tam"]


            last_data_ok = time.time()

            payload = json.dumps({
                "ts": int(time.time()),
                **data
            })
            safe_publish(client, TOP_JSON, payload, qos=1)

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
