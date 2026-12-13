"""PARTIE 4 - Structured Streaming depuis Kafka.

Lancer depuis Jupyter :
  python /workspace/spark_jobs/part4_streaming.py

Demarre quatre requetes : console brute, Bronze texte, comptage complet
et fenetre avec watermark. Ctrl+C arrete proprement les requetes.
"""
from pyspark.sql import functions as F
from common import (get_spark, EVENT_SCHEMA, KAFKA_PACKAGE, KAFKA_BOOTSTRAP,
                    KAFKA_TOPIC, BRONZE_RAW, CHECKPOINTS, TS_FORMAT)


spark = get_spark("UrgenceNet-Part4-Streaming", packages=KAFKA_PACKAGE)
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", KAFKA_TOPIC)
       .option("startingOffsets", "latest")
       .option("failOnDataLoss", "false")
       .load())

json_value = F.col("value").cast("string")
parsed = (raw
          .select(F.col("timestamp").alias("kafka_timestamp"),
                  F.col("partition"), F.col("offset"),
                  F.col("key").cast("string").alias("kafka_key"),
                  json_value.alias("json"),
                  F.from_json(json_value, EVENT_SCHEMA,
                              {"timestampFormat": TS_FORMAT}).alias("event"))
          .select("kafka_timestamp", "partition", "offset", "kafka_key", "json",
                  "event.*"))

console_raw = (parsed
               .select("visit_id", "patient_id", "facility_id", "status",
                       "priority", "wait_minutes", "transfer_to", "event_time")
               .writeStream.format("console")
               .outputMode("append")
               .option("truncate", "false")
               .trigger(processingTime="5 seconds")
               .start())

bronze_raw = (parsed.select("json")
              .writeStream.format("text")
              .outputMode("append")
              .option("path", BRONZE_RAW)
              .option("checkpointLocation", f"{CHECKPOINTS}/part4_bronze")
              .trigger(processingTime="5 seconds")
              .start())

triaged_counts = (parsed.filter(F.col("status") == "TRIAGED")
                  .groupBy("city", "priority")
                  .count()
                  .writeStream.format("console")
                  .outputMode("complete")
                  .option("truncate", "false")
                  .trigger(processingTime="5 seconds")
                  .start())

watermarked = (parsed.withWatermark("event_time", "10 minutes")
               .groupBy(F.window("event_time", "10 minutes"))
               .count()
               .writeStream.format("console")
               .outputMode("append")
               .option("truncate", "false")
               .trigger(processingTime="5 seconds")
               .start())

print("Requetes demarrees :", [q.id for q in spark.streams.active])
print("Bronze :", BRONZE_RAW)
print("Checkpoint :", f"{CHECKPOINTS}/part4_bronze")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    for query in spark.streams.active:
        query.stop()
finally:
    spark.stop()
