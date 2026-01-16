#!/usr/bin/env python3

import os
import ssl
import time
import uuid
import threading
from pathlib import Path
from datetime import datetime

import paho.mqtt.client as mqtt
from dotenv import load_dotenv
import certifi

# ======================================================
# ENV
# ======================================================

ENV_PATH = Path(__file__).parent.parent.parent.parent / ".env"
load_dotenv(ENV_PATH)

MQTT_BROKER = os.getenv("MQTT_BROKER")
MQTT_PORT = int(os.getenv("MQTT_PORT", "8883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
BASE_CLIENT_ID = os.getenv("MQTT_CLIENT_ID", "snapshot-monitor")

CLIENT_ID = f"{BASE_CLIENT_ID}-{uuid.uuid4().hex[:8]}"
TOPIC_FILTER = "unsAv1.0/#"

# ======================================================
# SNAPSHOT CONFIG
# ======================================================

SNAPSHOT_COUNT = 12
SNAPSHOT_SECONDS = 20
OUTPUT_DIR = Path("snapshots_txt")
OUTPUT_DIR.mkdir(exist_ok=True)

# ======================================================
# STATE
# ======================================================

lock = threading.Lock()
active_topics: set[str] = set()
connected = False

# ======================================================
# MQTT CALLBACKS (API v2)
# ======================================================

def on_connect(client, userdata, flags, reason_code, properties):
    global connected
    if reason_code == 0:
        connected = True
        print(f"[+] Conectado a {MQTT_BROKER}:{MQTT_PORT}")
        client.subscribe(TOPIC_FILTER, qos=1)
    else:
        raise RuntimeError(f"Falló conexión MQTT: {reason_code}")

def on_disconnect(client, userdata, flags, reason_code, properties):
    global connected
    connected = False
    print(f"[!] Desconectado ({reason_code})")

def on_message(client, userdata, msg):
    # SOLO marca actividad
    with lock:
        active_topics.add(msg.topic)

# ======================================================
# MAIN
# ======================================================

def main():
    global connected

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        protocol=mqtt.MQTTv311,
        clean_session=True,
    )

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    if MQTT_USERNAME and MQTT_PASSWORD:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    # TLS idéntico al código que sí conecta
    if MQTT_PORT == 8883:
        client.tls_set(
            ca_certs=certifi.where(),
            certfile=None,
            keyfile=None,
            cert_reqs=ssl.CERT_REQUIRED,
            tls_version=ssl.PROTOCOL_TLSv1_2,
        )
        client.tls_insecure_set(False)

    print(f"[*] Conectando a {MQTT_BROKER}:{MQTT_PORT}")
    print(f"[*] Client ID: {CLIENT_ID}")

    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_start()

    # Esperar conexión
    t0 = time.time()
    while not connected and time.time() - t0 < 10:
        time.sleep(0.1)

    if not connected:
        raise RuntimeError("No se logró conectar al broker")

    # ======================================================
    # SNAPSHOTS
    # ======================================================

    for i in range(1, SNAPSHOT_COUNT + 1):
        with lock:
            active_topics.clear()

        snapshot_start = datetime.now()
        print(f"[SNAPSHOT {i}] capturando actividad...")

        time.sleep(SNAPSHOT_SECONDS)

        snapshot_end = datetime.now()

        with lock:
            snapshot_topics = sorted(active_topics)

        file_path = OUTPUT_DIR / f"snapshot_{i:02d}.txt"

        with open(file_path, "w", encoding="utf-8") as f:
            f.write(f"SNAPSHOT {i}\n")
            f.write(f"START: {snapshot_start.isoformat()}\n")
            f.write(f"END:   {snapshot_end.isoformat()}\n")
            f.write(f"ACTIVE_TOPICS: {len(snapshot_topics)}\n\n")

            for topic in snapshot_topics:
                f.write(topic + "\n")

        print(f"[✓] Snapshot {i}: {len(snapshot_topics)} tópicos → {file_path.name}")

    client.loop_stop()
    client.disconnect()

    print("[✓] Captura finalizada")

# ======================================================

if __name__ == "__main__":
    main()
