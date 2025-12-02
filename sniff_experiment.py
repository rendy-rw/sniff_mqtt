import paho.mqtt.client as mqtt
import csv
import os
from datetime import datetime

# --- KONFIGURASI ---
BROKER_ADDRESS = "127.0.0.1"
PORT = 1883
TOPIC_DATA = "seismic/uplink/#"
TOPIC_CONTROL = "experiment/set_distance" 
FILENAME = "data_tesis_remote.csv"

# Variabel Global
current_distance = "0" # Default
node_last_rssi = {}

# --- SETUP CSV ---
if not os.path.exists(FILENAME):
    with open(FILENAME, mode='w', newline='') as file:
        writer = csv.writer(file)
        # Kolom lengkap untuk Tesis
        writer.writerow(["timestamp", "node_id", "distance_m", "rssi_downlink", "len_bytes", "seq_int", "raw_hex", "type"])

print(f"--- SNIFFER REMOTE MODE (PAHO v2 FIX) ---")
print(f"1. Data Source: {TOPIC_DATA}")
print(f"2. Control Topic: {TOPIC_CONTROL}")
print(f"Logging to: {FILENAME}\n")

# --- CALLBACKS ---
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("Connected to Broker!")
        client.subscribe([(TOPIC_DATA, 0), (TOPIC_CONTROL, 0)])
    else:
        print(f"Failed to connect: {rc}")

def on_message(client, userdata, msg):
    global current_distance
    
    try:
        payload_str = msg.payload.decode("utf-8").strip()

        # [A] KONTROL JARAK (DARI HP/DASHBOARD)
        if msg.topic == TOPIC_CONTROL:
            current_distance = payload_str
            print(f"\n>>> JARAK UPDATE: {current_distance} METER <<<\n")
            return

        # [B] DATA WEMOS
        arrival_time = datetime.now().isoformat()
        node_id = msg.topic.split("/")[-1]
        
        # TIPE 1: STATUS
        if "stat=" in payload_str or "sys=" in payload_str:
            # Ambil RSSI jika ada (Self-Reporting Wemos)
            if "rssi=" in payload_str:
                try:
                    val = payload_str.split("rssi=")[1].split("&")[0]
                    node_last_rssi[node_id] = val
                except: pass
            # Opsional: Log status jika mau

        # TIPE 2: DATA SEISMIK (HEX STRING)
        elif len(payload_str) > 20:
            # Bersihkan Header <ID> jika masih ada
            clean_hex = payload_str
            if ">" in payload_str: 
                clean_hex = payload_str.split(">")[1]
            
            # Hitung Panjang Byte
            length_bytes = len(clean_hex) / 2
            
            # Ambil Sequence (2 Char Pertama) & Convert ke Int
            seq_hex = clean_hex[:2]
            try: 
                seq_int = int(seq_hex, 16)
            except: 
                seq_int = -1
            
            # Ambil RSSI dari memori
            rssi = node_last_rssi.get(node_id, "N/A")
            
            # SIMPAN KE CSV
            with open(FILENAME, mode='a', newline='') as file:
                writer = csv.writer(file)
                writer.writerow([arrival_time, node_id, current_distance, rssi, length_bytes, seq_int, clean_hex, "DATA"])
            
            print(f"[{current_distance}m] {node_id} | Seq:{seq_int:03d} | RSSI:{rssi}")

    except Exception as e:
        print(f"Error: {e}")

# INIT CLIENT (PAHO V2 COMPATIBLE)
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, "Sniffer_Remote_Laptop")
client.on_connect = on_connect
client.on_message = on_message

try:
    client.connect(BROKER_ADDRESS, PORT)
    client.loop_forever()
except KeyboardInterrupt:
    print("\nSelesai.")