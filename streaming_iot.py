import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# ============================================================
# 1️⃣ Création de la session Spark Streaming
# ============================================================
spark = (
    SparkSession.builder
    .appName("Streaming-IoT")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("✅ Spark Streaming session initialized")

# ============================================================
# 2️⃣ Lecture du flux depuis une socket locale
# ============================================================
df_stream = (
    spark.readStream
    .format("socket")
    .option("host", "localhost")
    .option("port", 9999)
    .load()
)

# ============================================================
# 3️⃣ Définition du schéma et parsing JSON
# ============================================================
schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temp", DoubleType()),
    StructField("timestamp", StringType())
])

df_parsed = (
    df_stream
    .select(from_json(col("value"), schema).alias("data"))
    .select("data.*")
    .withColumn("timestamp", col("timestamp").cast(TimestampType()))
)

# ============================================================
# 4️⃣ Agrégation temporelle glissante (1 min, glisse toutes les 30 s)
# ============================================================
df_agg = (
    df_parsed
    .groupBy(
        window(col("timestamp"), "1 minute", "30 seconds"),
        col("sensor_id")
    )
    .agg(avg("temp").alias("avg_temp"))
)

# ============================================================
# 5️⃣ Sortie console (outputMode = complete)
# ============================================================
query_console = (
    df_agg.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .start()
)

# ============================================================
# 6️⃣ Sortie Parquet avec checkpoint
# ============================================================
output_path = os.path.join(os.getcwd(), "data", "output", "streaming_temp.parquet")
checkpoint_path = os.path.join(os.getcwd(), "data", "checkpoints", "streaming_temp")

query_parquet = (
    df_agg.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", output_path)
    .option("checkpointLocation", checkpoint_path)
    .trigger(processingTime="30 seconds")
    .start()
)

# ============================================================
# 7️⃣ Attente des streams
# ============================================================
query_console.awaitTermination()
query_parquet.awaitTermination()
