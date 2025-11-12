# optimisation_pipeline.py
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast

# ============================================================
# 1️⃣ Initialisation Spark
# ============================================================
spark = (
    SparkSession.builder
    .appName("Optimisation-Spark")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

base_dir = os.path.dirname(os.path.abspath(__file__))
logs_path = os.path.join(base_dir, "data", "output", "logs_hourly")
users_path = os.path.join(base_dir, "data", "users.csv")

# ============================================================
# 2️⃣ Chargement du pipeline du Lab 2
# ============================================================
print("=== Chargement des données logs_hourly ===")
df_logs = spark.read.parquet(logs_path)
df_logs.show(5)

print("=== Plan d'exécution initial ===")
df_logs.explain(True)

# ============================================================
# 3️⃣ Étudier et ajuster le partitionnement
# ============================================================
for num_partitions in [2, 4, 8]:
    print(f"\n--- Test avec {num_partitions} partitions ---")
    start_time = time.time()

    df_opt = df_logs.repartition(num_partitions)
    df_opt.cache()  # mise en cache pour accélérer les traitements suivants
    df_opt.count()  # déclenche le calcul

    duration = time.time() - start_time
    print(f"Temps d'exécution avec {num_partitions} partitions : {duration:.2f} sec")
    print(f"Nombre de partitions réelles : {df_opt.rdd.getNumPartitions()}")

# ============================================================
# 4️⃣ Jointure optimisée avec Broadcast
# ============================================================
print("\n=== Chargement du fichier users.csv ===")
df_users = spark.read.csv(users_path, header=True, inferSchema=True)
print(f"Nombre de lignes dans users : {df_users.count()}")

# jointure optimisée (broadcast)
start_time = time.time()
df_joined = df_opt.join(broadcast(df_users), df_opt.hour == df_users.id, "left")
df_joined.cache()
df_joined.count()
duration = time.time() - start_time

print(f"✅ Jointure effectuée en {duration:.2f} secondes")

# ============================================================
# 5️⃣ Ajout d’un checkpoint (tolérance aux pannes)
# ============================================================
checkpoint_dir = os.path.join(base_dir, "data", "checkpoint")
spark.sparkContext.setCheckpointDir(checkpoint_dir)

df_checkpointed = df_joined.checkpoint()
print("✅ Checkpoint créé.")

# ============================================================
# 6️⃣ Observation finale
# ============================================================
print("=== Plan d'exécution final ===")
df_checkpointed.explain(True)

print(f"Nombre final de partitions : {df_checkpointed.rdd.getNumPartitions()}")
print(f"Nombre total de lignes finales : {df_checkpointed.count()}")

spark.stop()
