# /home/raspberrypi/hydrobox-edge/sensor_publisher.py
import json, time, uuid, re, glob, sys, threading, binascii
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883
MQTT_USER   = "hydrobox"
MQTT_PASS   = "fokinpipol123"
CLIENT_ID   = f"hydrobox-pub-{uuid.uuid4().hex[:6]}"

TOPIC_SENS_POOLKIT = "hydrobox/sensors/poolkit"
TOPIC_SENS_AMBIENT = "hydrobox/sensors/ambient"
TOPIC_SENS_LEVEL   = "hydrobox/sensors/level"
TOPIC_DEBUG        = "hydrobox/debug/publisher"
TOPIC_RAW          = "hydrobox/debug/raw"
TOPIC_RAW_HEX      = "hydrobox/debug/raw_hex"
TOPIC_STATUS       = "hydrobox/publisher/status"

PORT_CANDIDATES = ["/dev/ttyACM*", "/dev/ttyUSB*"]
BAUD_CANDIDATES = [9600]  # donde vimos OK:...

INIT_CMDS    = ["STREAM=1\r\n", "STREAM ON\r\n"]  # modo continuo
FALLBACK_CMDS = [
    "DATA\r\n", "DATA\n", "READ\r\n", "READ\n",
    "ALL\r\n", "ALL\n", "VALUES\r\n", "VALUES\n"
]
FALLBACK_AFTER_S = 10.0    # si no hay datos en 10s, intenta fallback
HEARTBEAT_EVERY  = 5.0

_connected = threading.Event()

def now_iso(): return datetime.now(timezone.utc).isoformat()

def find_serial_port():
    ports = []
    for patt in PORT_CANDIDATES: ports += glob.glob(patt)
    ports = sorted(set(ports))
    return ports[0] if ports else None

def normalize_and_parse(line: str):
    line = line.strip()
    d = {}
    # ignora acuses
    up = line.upper()
    if up.startswith("OK:") or up.startswith("ERR:"):
        return d
    # JSON
    if line.startswith("{") and line.endswith("}"):
        try:
            raw = json.loads(line)
            mapping = {
                "ph":"ph","orp":"orp","ce":"orp",
                "temp_agua":"temp_agua","t_agua":"temp_agua","tagua":"temp_agua","tempagua":"temp_agua",
                "tam":"tam","temp_ambiente":"tam","temp_aire":"tam","t_amb":"tam","t_aire":"tam","temp":"tam",
                "hum":"hum","humedad":"hum",
                "us_cm":"us_cm","ultrasonico":"us_cm","nivel":"us_cm","nivel_cm":"us_cm","distancia":"us_cm","distance_cm":"us_cm",
            }
            for k,v in raw.items():
                k2 = k.strip().lower()
                if k2 in mapping:
                    try: d[mapping[k2]] = float(v)
                    except: pass
            return d
        except: pass
    # K:V o K=V
    if (":" in line) or ("=" in line):
        parts = re.split(r'[;,\s]+', line)
        for part in parts:
            if not part or (":" not in part and "=" not in part): continue
            k,v = part.split(":",1) if ":" in part else part.split("=",1)
            k = k.strip().lower(); v = v.strip()
            if   k in ("ph",): key="ph"
            elif k in ("orp","ce"): key="orp"
            elif k in ("temp_agua","t_agua","tagua","tempagua","tempwater","temp_agua_c"): key="temp_agua"
            elif k in ("tam","temp_ambiente","temp_aire","t_amb","t_aire","temp"): key="tam"
            elif k in ("hum","humedad","h_amb"): key="hum"
            elif k in ("us_cm","ultrasonico","nivel","nivel_cm","distancia","distance_cm"): key="us_cm"
            else: continue
            try: d[key] = float(v)
            except: pass
        return d
    # CSV
    if "," in line:
        vals = [x.strip() for x in line.split(",")]
        try:
            if len(vals)>=3:
                d["ph"]=float(vals[0]); d["orp"]=float(vals[1]); d["temp_agua"]=float(vals[2])
            if len(vals)>=5:
                d["tam"]=float(vals[3]); d["hum"]=float(vals[4])
            if len(vals)>=6:
                d["us_cm"]=float(vals[5])
        except: pass
    return d

def on_connect(cli, userdata, flags, rc):
    if rc == 0:
        cli.publish(TOPIC_STATUS, "online", qos=1, retain=True)
        cli.publish(TOPIC_DEBUG, "Conectado a MQTT", qos=0)
        _connected.set()
    else:
        cli.publish(TOPIC_DEBUG, f"Fallo connect rc={rc}", qos=0)

def build_client():
    cli = mqtt.Client(client_id=CLIENT_ID)
    cli.username_pw_set(MQTT_USER, MQTT_PASS)
    cli.will_set(TOPIC_STATUS, "offline", qos=1, retain=True)
    cli.on_connect = on_connect
    cli.connect(BROKER_HOST, BROKER_PORT, 30)
    cli.loop_start()
    return cli

def main():
    try:
        import serial
    except Exception:
        print("Instala pyserial: pip install pyserial"); sys.exit(1)

    port = find_serial_port()
    if not port:
        print("No hay /dev/ttyACM* ni /dev/ttyUSB*"); sys.exit(2)

    cli = build_client()
    _connected.wait(5)
    cli.publish(TOPIC_DEBUG, f"Publisher iniciando en {port}", qos=0)

    ser = None
    for BAUD in BAUD_CANDIDATES:
        try:
            ser = serial.Serial(port, BAUD, timeout=2, write_timeout=1)
            ser.setDTR(True); ser.setRTS(True)
            time.sleep(2)
            ser.reset_input_buffer()
            cli.publish(TOPIC_DEBUG, f"Serial OK {port} @ {BAUD}", qos=0)
            print(f"[PUBLISHER] usando serial {port} @ {BAUD}")
            break
        except Exception as e:
            cli.publish(TOPIC_DEBUG, f"Error abriendo {port} @ {BAUD}: {e}", qos=0)
            if ser: ser.close(); ser=None
    if ser is None: sys.exit(3)

    # --- Modo streaming + reintentos ---
    for cmd in INIT_CMDS:
        try:
            ser.write(cmd.encode()); time.sleep(0.1)
            cli.publish(TOPIC_DEBUG, f"TX INIT: {cmd.strip()}", qos=0)
        except Exception as e:
            cli.publish(TOPIC_DEBUG, f"Error INIT: {e}", qos=0)

    last_data_ok   = time.time()
    last_hb        = 0.0
    fallback_index = 0
    streaming_confirmed = False

    try:
        while True:
            now = time.time()

            # Heartbeat
            if now - last_hb >= HEARTBEAT_EVERY:
                cli.publish(TOPIC_DEBUG, "HB: publisher vivo", qos=0)
                last_hb = now

            # ¿No llega nada parseable? intenta fallbacks cada X s
            if (now - last_data_ok) >= FALLBACK_AFTER_S:
                # Enviar 2 variantes (CRLF y LF) del mismo comando
                base = FALLBACK_CMDS[fallback_index % len(FALLBACK_CMDS)]
                cmds = [base]
                # alterna CRLF / LF si solo vino con \n
                if base.endswith("\n") and not base.endswith("\r\n"):
                    cmds = [base, base.replace("\n", "\r\n")]
                for cmd in cmds:
                    try:
                        ser.write(cmd.encode())
                        cli.publish(TOPIC_DEBUG, f"TX RETRY: {cmd.strip()}", qos=0)
                        time.sleep(0.08)
                    except Exception as e:
                        cli.publish(TOPIC_DEBUG, f"Error RETRY: {e}", qos=0)
                fallback_index += 1
                # no spamear; espera a lectura
                last_data_ok = now  # desplaza el timer para evitar bombardeo

            # Lectura
            try:
                bline = ser.readline()
                if bline:
                    cli.publish(TOPIC_RAW_HEX, binascii.hexlify(bline).decode(), qos=0)
                line = bline.decode(errors="replace").strip()
            except Exception as e:
                cli.publish(TOPIC_DEBUG, f"Error readline: {e}", qos=0)
                line = ""

            cli.publish(TOPIC_RAW, line if line else "(empty)", qos=0)

            if not line:
                continue

            data = normalize_and_parse(line)
            if not data:
                # Si el firmware confirmara STREAM activado con algo especial, márcalo aquí
                # if line.upper().startswith("OK:STREAM"):
                #     streaming_confirmed = True
                #     cli.publish(TOPIC_DEBUG, "STREAM confirmado por firmware", qos=0)
                continue

            # ¡Tenemos datos!
            last_data_ok = time.time()

            ts = now_iso()
            if all(k in data for k in ("ph","orp","temp_agua")):
                cli.publish(TOPIC_SENS_POOLKIT, json.dumps({"ph":data["ph"],"orp":data["orp"],"temp_agua":data["temp_agua"],"ts":ts}), qos=1)
            if "tam" in data and "hum" in data:
                cli.publish(TOPIC_SENS_AMBIENT, json.dumps({"tam":data["tam"],"hum":data["hum"],"ts":ts}), qos=1)
            if "us_cm" in data:
                cli.publish(TOPIC_SENS_LEVEL, json.dumps({"us_cm":data["us_cm"],"ts":ts}), qos=1)

            time.sleep(0.02)
    except KeyboardInterrupt:
        pass
    finally:
        try: ser.close()
        except: pass
        cli.loop_stop(); cli.disconnect()

if __name__ == "__main__":
    main()
