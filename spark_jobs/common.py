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


def get_spark(app_name):
    spark = (SparkSession.builder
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
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
             .getOrCreate())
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
