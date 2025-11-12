# pipeline_logs.py
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, hour, count, desc, avg

# ============================================================
# 1️⃣ Initialisation Spark
# ============================================================
spark = SparkSession.builder.appName("Pipeline-Logs-Batch").getOrCreate()

base_dir = os.path.dirname(os.path.abspath(__file__))
data_path = os.path.join(base_dir, "data", "logs_web.csv")

# ============================================================
# 2️⃣ Chargement des logs web
# ============================================================
df_logs = spark.read.option("header", True).csv(data_path, inferSchema=True)

print("=== Aperçu des logs ===")
df_logs.show(5)

# Infos sur le dataset distribué
print(f"Nombre total de lignes : {df_logs.count()}")
print(f"Nombre de partitions initiales : {df_logs.rdd.getNumPartitions()}")

# ============================================================
# 3️⃣ Transformation des données
# ============================================================
df_logs = df_logs.withColumn("url_path", split(col("url"), "/").getItem(3))  # /home -> home
df_logs = df_logs.withColumn("hour", hour(col("timestamp")))

# ============================================================
# 4️⃣ Agrégations
# ============================================================

# 4.1 — Nombre de visites par heure
df_stats_hourly = df_logs.groupBy("hour").agg(count("*").alias("visits"))

# 4.2 — Nombre de visites par navigateur
df_stats_browser = df_logs.groupBy("user_agent").agg(count("*").alias("visits"))

# 4.3 — Top 10 des pages les plus vues
df_top_pages = df_logs.groupBy("url_path").agg(count("*").alias("views")) \
    .orderBy(desc("views")) \
    .limit(10)

print("=== Stats horaires ===")
df_stats_hourly.show()
print("=== Stats navigateurs ===")
df_stats_browser.show()
print("=== Top 10 pages ===")
df_top_pages.show()

# ============================================================
# 5️⃣ Sauvegardes en Parquet
# ============================================================
output_dir = os.path.join(base_dir, "data", "output")
os.makedirs(output_dir, exist_ok=True)

# Sauvegarde principale
df_stats_hourly.write.mode("overwrite").parquet(os.path.join(output_dir, "logs_hourly"))
# Sauvegarde des top pages
df_top_pages.write.mode("overwrite").parquet(os.path.join(output_dir, "top10_pages"))

print("✅ Sauvegarde terminée.")

# ============================================================
# 6️⃣ Documentation des performances
# ============================================================
print(f"Partitions après transformations : {df_logs.rdd.getNumPartitions()}")
print(f"Nombre total de lignes traitées : {df_logs.count()}")

# ============================================================
# 7️⃣ Visualisation Pandas
# ============================================================
df_top_pages_pandas = df_top_pages.toPandas()
print("=== Top 10 Pandas ===")
print(df_top_pages_pandas)

spark.stop()
