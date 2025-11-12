import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import os

# Répertoire de sortie
os.makedirs("data", exist_ok=True)

# Nombre de lignes à générer
N = 1_000_000   # 1 million de logs

# Génération des colonnes
start_time = datetime(2025, 10, 12, 8, 0, 0)
timestamps = [start_time + timedelta(seconds=i) for i in range(N)]
user_ids = np.random.randint(1, 5000, N)
urls = np.random.choice([
    "https://edf.com/home",
    "https://edf.com/dashboard",
    "https://edf.com/login",
    "https://edf.com/settings",
    "https://edf.com/contact",
    "https://edf.com/analytics",
    "https://edf.com/help"
], N)
response_times = np.round(np.random.uniform(0.05, 1.5, N), 3)
status_codes = np.random.choice([200, 200, 200, 403, 404, 500],
                                N, p=[0.7, 0.1, 0.05, 0.05, 0.05, 0.05])
user_agents = np.random.choice(["Chrome", "Firefox", "Edge", "Safari"], N)

# Création du DataFrame
df = pd.DataFrame({
    "timestamp": timestamps,
    "user_id": user_ids,
    "url": urls,
    "response_time": response_times,
    "status_code": status_codes,
    "user_agent": user_agents
})

# Sauvegarde
output_path = os.path.join("data", "logs_web.csv")
df.to_csv(output_path, index=False)

print(f"✅ Dataset généré avec succès : {N:,} lignes dans {output_path}")
