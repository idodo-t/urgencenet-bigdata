"""Configuration commune : SparkSession connectee au cluster + acces S3A vers MinIO + schemas explicites.
Ce module n'est utilise que cote DRIVER (ne jamais l'appeler depuis une lambda/UDF executee sur les workers)."""
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, TimestampType, DoubleType)

MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
RESULTS_DIR = os.environ.get("RESULTS_DIR", "/workspace/results")

HISTORY_PATH = "s3a://lake/bronze/history/urgences_history.jsonl"
FACILITIES_PATH = "s3a://lake/bronze/reference/facilities.json"
SILVER_HISTORY = "s3a://lake/silver/urgences_history/"
BRONZE_RAW = "s3a://lake/bronze/urgences_raw/"
SILVER_CLEAN = "s3a://lake/silver/urgences_clean/"
GOLD_KPI = "s3a://lake/gold/kpi_facility_10min/"
GRAPH_ANALYSIS = "s3a://lake/gold/graph_analysis"
GRAPHFRAMES_METRICS = f"{GRAPH_ANALYSIS}/graphframes_metrics/"
GRAPHFRAMES_MOTIFS = f"{GRAPH_ANALYSIS}/graphframes_motifs/"
GRAPHFRAMES_ANOMALIES = f"{GRAPH_ANALYSIS}/graphframes_anomalies/"
GRAPHX_EXPORT_VERTICES = f"{GRAPH_ANALYSIS}/graphx_export_vertices/"
GRAPHX_EXPORT_EDGES = f"{GRAPH_ANALYSIS}/graphx_export_edges/"
GRAPHX_METRICS = f"{GRAPH_ANALYSIS}/graphx_metrics/"
GRAPH_COMPARISON = f"{GRAPH_ANALYSIS}/graphframes_graphx_comparison/"
CHECKPOINTS = "s3a://lake/checkpoints"
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "urgences")

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.1"
GRAPHFRAMES_PACKAGE = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"


def get_spark(app_name, packages=None, extra_configs=None):
    builder = (SparkSession.builder
               .appName(app_name)
               .master(MASTER)
               .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "jupyter"))
               .config("spark.driver.bindAddress", "0.0.0.0")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.executor.memory", "1g")
               .config("spark.cores.max", "4")
               # --- S3A -> MinIO
               .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
               .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
               .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
               .config("spark.hadoop.fs.s3a.path.style.access", "true")
               .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
               .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    if packages:
        builder = builder.config("spark.jars.packages", packages)
    for key, value in (extra_configs or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(RESULTS_DIR, exist_ok=True)
    return spark


# Schema explicite des evenements (reutilise en Partie 4 avec from_json)
EVENT_SCHEMA = StructType([
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("facility_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("priority", IntegerType(), True),
    StructField("wait_minutes", IntegerType(), True),
    StructField("department", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("transfer_to", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

FACILITY_SCHEMA = StructType([
    StructField("facility_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("hospital_group", StringType(), True),
    StructField("type", StringType(), True),
    StructField("beds", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
