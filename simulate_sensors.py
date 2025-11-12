import socket
import json
import time
import random
from datetime import datetime

HOST = "localhost"
PORT = 9999

def generate_sensor_data():
    return {
        "sensor_id": random.randint(1, 5),
        "temp": round(random.uniform(20.0, 30.0), 2),
        "timestamp": datetime.now().isoformat()
    }

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.connect((HOST, PORT))
    print(f"✅ Connected to {HOST}:{PORT}. Sending data...\n")
    while True:
        data = generate_sensor_data()
        message = json.dumps(data) + "\n"
        s.sendall(message.encode("utf-8"))
        print("📡 Sent:", message.strip())
        time.sleep(2)  # Send one message every 2 seconds
