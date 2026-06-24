from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    TimestampType,
    StringType,
    DoubleType
)

from pyspark.sql.functions import (
    col,
    avg,
    min,
    max,
    count,
    when,
    window
)

# =====================================================
# Spark Session
# =====================================================

spark = SparkSession.builder \
    .appName("StreamingCapteurs") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# HDFS Paths
# =====================================================

HDFS_HOST = "localhost"

source_path = f"hdfs://{HDFS_HOST}:8020/streaming/capteurs"

checkpoint_stats = \
    f"hdfs://{HDFS_HOST}:8020/streaming/checkpoints/capteurs_stats"

checkpoint_alertes = \
    f"hdfs://{HDFS_HOST}:8020/streaming/checkpoints/capteurs_alertes"

output_stats = \
    f"hdfs://{HDFS_HOST}:8020/streaming/output/stats"

output_alertes = \
    f"hdfs://{HDFS_HOST}:8020/streaming/output/alertes"

# =====================================================
# Schema
# =====================================================

schema_capteurs = StructType([
    StructField("id", IntegerType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("capteur", StringType(), True),
    StructField("valeur", DoubleType(), True),
    StructField("unite", StringType(), True)
])

# =====================================================
# Read Streaming CSV files from HDFS
# =====================================================

df_stream = spark.readStream \
    .format("csv") \
    .option("header", "true") \
    .option("maxFilesPerTrigger", 1) \
    .schema(schema_capteurs) \
    .load(source_path)

# =====================================================
# Anomaly Detection
# TEMP > 35
# HUM > 80
# =====================================================

df_capteurs = df_stream.withColumn(
    "statut",
    when(
        (col("capteur").contains("TEMP")) &
        (col("valeur") > 35),
        "ANORMAL"
    )
    .when(
        (col("capteur").contains("HUM")) &
        (col("valeur") > 80),
        "ANORMAL"
    )
    .otherwise("NORMAL")
)

# =====================================================
# Alerts
# =====================================================

alertes = df_capteurs.filter(
    col("statut") == "ANORMAL"
)

# =====================================================
# Statistics
# Window aggregation required for parquet sink
# =====================================================

stats_capteurs = df_capteurs.groupBy(
    window(col("timestamp"), "1 minute"),
    col("capteur")
).agg(
    avg("valeur").alias("moyenne"),
    min("valeur").alias("valeur_min"),
    max("valeur").alias("valeur_max"),
    count("*").alias("nombre_mesures")
)

# =====================================================
# Filter by average threshold
# =====================================================

SEUIL_MOYENNE = 30

stats_filtrees = stats_capteurs.filter(
    col("moyenne") > SEUIL_MOYENNE
)

# =====================================================
# Console Output - Statistics
# =====================================================

query_console_stats = stats_filtrees.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .start()

# =====================================================
# Console Output - Alerts
# =====================================================

query_console_alertes = alertes.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .start()

# =====================================================
# Save Alerts to HDFS (Parquet)
# =====================================================

query_alertes_hdfs = alertes.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", output_alertes) \
    .option(
        "checkpointLocation",
        checkpoint_alertes
    ) \
    .trigger(processingTime="10 seconds") \
    .start()

# =====================================================
# Save Statistics to HDFS (Parquet)
# =====================================================

query_stats_hdfs = stats_filtrees.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", output_stats) \
    .option(
        "checkpointLocation",
        checkpoint_stats
    ) \
    .trigger(processingTime="10 seconds") \
    .start()

# =====================================================
# Wait forever
# =====================================================

spark.streams.awaitAnyTermination()