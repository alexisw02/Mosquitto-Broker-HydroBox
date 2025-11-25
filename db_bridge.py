#!/usr/bin/env python3
import os, json, uuid, threading, time, math
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime

import paho.mqtt.client as mqtt
import pymysql as mysql

from mqtt_config import *

DBG_TOPIC_LOG = "hydrobox/dbbridge/log"
DBG_TOPIC_STATE = "hydrobox/dbbridge/state"

def dbg_publish(cli, topic, msg):
    try:
        cli.publish(topic, msg, qos=0, retain=False)
    except:
        pass

def dbg_print(cli, *args):
    s = " ".join(str(a) for a in args)
    print(s, flush=True)
    dbg_publish(cli, DBG_TOPIC_LOG, s)

# --- SQL: ahora incluye id_hortaliza ---
INSERT_SQL = """
INSERT INTO registro_mediciones
(id_hortaliza, ph_value, ce_value, tagua_value, us_value, tam_value, hum_value, fecha)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
"""
SELECT_CROP_SQL = "SELECT id_hortaliza FROM seleccion_hortalizas WHERE seleccion=1 LIMIT 1"

PUBLISH_INTERVAL_SECONDS = 10      # intento de insert cada 10s
REFRESH_CROP_EVERY_SEC   = 25      # re-consultar cultivo seleccionado

def round_2(x):
    return Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.last = {
            "ph": None,
            "orp": None,
            "temp_agua": None,
            "us_cm": None,
            "tam": None,
            "hum": None,
        }
        self.last_update_time = None

    def update(self, d: dict):
        with self.lock:
            updated = False
            for k in self.last.keys():
                if k not in d:
                    continue

                v = d[k]
                if v is None:
                    continue

                try:
                    v = float(v)
                except:
                    continue

                # ⛔ filtros de valores imposibles
                if k == "tam" and v < -100.0:
                    # temperatura ambiente imposible → sin dato
                    self.last[k] = None
                elif k == "us_cm" and v < 0:
                    # nivel negativo tampoco tiene sentido
                    self.last[k] = None
                else:
                    self.last[k] = v
                    updated = True

            if updated:
                self.last_update_time = time.time()

    def snapshot(self):
        """Devuelve una copia de los últimos valores y el timestamp."""
        with self.lock:
            return dict(self.last), self.last_update_time



def connect_db():
    return mysql.connect(charset="utf8mb4", autocommit=False, **MYSQL_CONFIG)

def main():
    state = State()

    # --- MQTT ---
    def on_connect(cli, userdata, flags, rc):
        dbg_print(cli, f"[MQTT] Conectado rc={rc}")
        cli.subscribe("hydrobox/sensors/json", qos=QOS_SENSOR)
        dbg_print(cli, "[MQTT] Suscrito a hydrobox/sensors/json")
        cli.publish(DBG_TOPIC_STATE, "online", qos=1, retain=True)

    def on_message(cli, _, msg):
        try:
            d = json.loads(msg.payload.decode())
            if isinstance(d, dict):
                d = { (k.lower() if isinstance(k,str) else k): v for k,v in d.items() }
                state.update(d)
        except Exception as e:
            dbg_print(cli, "[MQTT] JSON decode error:", e)

    cid = f"{CLIENT_ID_PREFIX}-db-{uuid.uuid4().hex[:6]}"
    cli = mqtt.Client(client_id=cid, clean_session=False)
    cli.username_pw_set(MQTT_USER, MQTT_PASS)
    cli.will_set(DBG_TOPIC_STATE, "offline", qos=1, retain=True)
    cli.on_connect = on_connect
    cli.on_message = on_message
    cli.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
    cli.loop_start()

    # --- DB / Loop ---
    conn = None
    cur  = None
    last_insert = 0
    selected_crop_id = None
    last_crop_check  = 0
    last_sensor_update_inserted = None

    # Requeridos mínimos para insertar un registro
    REQUIRED_KEYS = ["ph","orp","temp_agua","hum"]  # us_cm y tam ahora son opcionales

    def ensure_db():
        nonlocal conn, cur
        if conn is None or not conn.open:
            conn = connect_db()
            cur = conn.cursor()
            dbg_print(cli, "[DB] Conectado a MySQL")

    def refresh_selected_crop():
        nonlocal selected_crop_id, last_crop_check
        now = time.time()
        if selected_crop_id is None or (now - last_crop_check) >= REFRESH_CROP_EVERY_SEC:
            cur.execute(SELECT_CROP_SQL)
            row = cur.fetchone()
            selected_crop_id = int(row[0]) if row else None
            last_crop_check = now
            dbg_print(cli, f"[DB] Cultivo seleccionado: {selected_crop_id}")

    try:
        dbg_print(cli, "[Bridge] Iniciado")
        while True:
            time.sleep(1)
            now = time.time()
            if now - last_insert < PUBLISH_INTERVAL_SECONDS:
                continue

            snap, snap_ts = state.snapshot()

            # Aún no tenemos ninguna lectura
            if snap_ts is None:
                continue

            # Checar sensores requeridos
            missing = [k for k in REQUIRED_KEYS if snap.get(k) is None]
            if missing:
                dbg_print(cli, f"[DB] Faltan sensores requeridos {missing}, no inserto.")
                continue

            # Evitar repetir exactamente la misma actualización
            if last_sensor_update_inserted is not None and snap_ts <= last_sensor_update_inserted:
                continue

            try:
                ensure_db()
                refresh_selected_crop()
                if selected_crop_id is None:
                    dbg_print(cli, "[DB] Sin id_hortaliza seleccionado, no inserto.")
                    continue

                fecha_local = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                # us_cm opcional
                us_val = Decimal("0.00")
                if snap.get("us_cm") is not None:
                    us_val = round_2(snap["us_cm"])

                # tam opcional (si sigue mal, se va como 0.00)
                tam_val = Decimal("0.00")
                if snap.get("tam") is not None:
                    tam_val = round_2(snap["tam"])

                # hum (requerido, pero por si acaso)
                hum_val = Decimal("0.00")
                if snap.get("hum") is not None:
                    hum_val = round_2(snap["hum"])

                row = (
                    selected_crop_id,
                    round_2(snap["ph"]),        # ph_value
                    round_2(snap["orp"]),       # ce_value
                    round_2(snap["temp_agua"]), # tagua_value
                    us_val,                     # us_value
                    tam_val,                    # tam_value
                    hum_val,                    # hum_value
                    fecha_local,
                )
                cur.execute(INSERT_SQL, row)
                conn.commit()
                last_insert = now
                last_sensor_update_inserted = snap_ts
                dbg_print(cli, "[DB] Insert OK:", row)
            except Exception as e:
                dbg_print(cli, "[DB] Error insert:", e)
                try:
                    if conn: conn.close()
                except:
                    pass
                conn = None
    except KeyboardInterrupt:
        pass
    finally:
        cli.publish(DBG_TOPIC_STATE, "offline", qos=1, retain=True)
        cli.loop_stop(); cli.disconnect()
        try:
            if cur: cur.close()
            if conn: conn.close()
        except:
            pass

if __name__ == "__main__":
    main()
