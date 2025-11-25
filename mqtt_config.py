# mqtt_config.py
BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883
MQTT_USER = "hydrobox"
MQTT_PASS = "fokinpipol123"
CLIENT_ID_PREFIX = "hydrobox-pi"

# Topics de sensores (JSON)
TOPIC_SENS_POOLKIT = "hydrobox/sensors/poolkit"
TOPIC_SENS_AMBIENT = "hydrobox/sensors/ambient"
TOPIC_SENS_LEVEL   = "hydrobox/sensors/level"

# Topics de actuadores
TOPIC_CMD_FMT   = "hydrobox/actuators/{device}/set"
TOPIC_STATE_FMT = "hydrobox/actuators/{device}/state"
TOPIC_STATUS    = "hydrobox/gateway/status"

# QoS/retention
QOS_SENSOR  = 1
QOS_COMMAND = 1
QOS_STATE   = 1
RETAIN_STATE = True

# MySQL Hostinger (habilita Remote MySQL y autoriza tu IP pública)
MYSQL_CONFIG = {
    "host":     "srv556.hstgr.io",
    "user":     "u281546799_root",
    "password": "FUEGOAZUl.1",
    "database": "u281546799_hydrobox",
    "port":     3306,
    "connect_timeout": 10,
}

