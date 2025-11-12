# tools/generate_industrial_dataset.py
import os, random
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

os.makedirs("data/raw", exist_ok=True)
N = 1_000_000  # start with 1M rows; reduce if disk/ram constrained

start = datetime(2025, 10, 11, 8, 0, 0)
timestamps = [ (start + timedelta(seconds=i)).isoformat() for i in range(N) ]

equipments = [f"EQ{str(i).zfill(3)}" for i in range(1,101)]  # 100 equipments
sensors = [f"S{1000 + i}" for i in range(1,501)]  # 500 sensors

data = {
    "timestamp": np.random.choice(timestamps, N),
    "equipment_id": np.random.choice(equipments, N),
    "sensor_id": np.random.choice(sensors, N),
    "vibration": np.round(np.random.normal(loc=50, scale=10, size=N), 2),  # arbitrary units
    "temperature": np.round(np.random.normal(loc=100, scale=5, size=N), 2),
    "pressure": np.round(np.random.normal(loc=101.3, scale=1.2, size=N), 2),
    "status_code": np.random.choice(["OK","WARN","CRIT"], N, p=[0.9,0.08,0.02])
}

df = pd.DataFrame(data)
df.to_csv("data/raw/industrial_monitoring_logs.csv", index=False)
print("✅ Generated data/raw/industrial_monitoring_logs.csv with", len(df), "rows")

# equipment metadata
meta = pd.DataFrame({
    "equipment_id": equipments,
    "location": np.random.choice(["PlantA","PlantB","PlantC"], len(equipments)),
    "model": np.random.choice(["M-A","M-B","M-C"], len(equipments))
})
meta.to_csv("data/raw/equipment_metadata.csv", index=False)
print("✅ Generated data/raw/equipment_metadata.csv")
