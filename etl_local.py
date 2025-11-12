# etl_local.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col, avg
import pandas as pd

# 1️⃣ Initialiser la SparkSession
spark = SparkSession.builder.appName("ETL-local").getOrCreate()

# 2️⃣ Charger le dataset local
df = spark.read.csv("data/users.csv", header=True, inferSchema=True)
print("=== Aperçu du dataset brut ===")
df.show(5)

# 3️⃣ Nettoyer les données
df_clean = df.filter(df.age.isNotNull()).filter(df.country != "Unknown")
print("=== Données nettoyées ===")
df_clean.show(5)

# 4️⃣ Ajouter la colonne “age_category”
df_with_agecat = df_clean.withColumn(
    "age_category",
    when(col("age") < 30, "jeune")
    .when(col("age") < 45, "adulte")
    .otherwise("senior")
)

print("=== Données avec catégorie d'âge ===")
df_with_agecat.select("name", "age", "age_category").show(5)

# 4️⃣ ter Grouper par country et age_category
df_grouped = df_with_agecat.groupBy("country", "age_category").agg(
    avg("salary").alias("avg_salary"),
    avg("age").alias("avg_age")
)

print("=== Revenu moyen par pays et catégorie d'âge ===")
df_grouped.show()

# 5️⃣ Sauvegarder en Parquet
output_path = "data/output/country_stats.parquet"
df_grouped.write.mode("overwrite").parquet(output_path)

print(f"✅ Fichier Parquet sauvegardé à : {output_path}")

# 🧠 Bonus : visualiser sous Pandas
df_pandas = df_grouped.toPandas()
print("=== Aperçu du résultat en Pandas ===")
print(df_pandas.head())

# Arrêter la session Spark
spark.stop()
