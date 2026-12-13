"""PARTIE 5 - Pipeline production Spark-Kafka -> Silver -> Delta Gold.

Lancer depuis Jupyter :
  python /workspace/spark_jobs/part5_pipeline.py

Le checkpoint garantit la reprise. Le sink Gold utilise un MERGE Delta par cle
(fenetre, etablissement, ville, groupe) pour rendre le replay idempotent.
"""
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import (get_spark, EVENT_SCHEMA, FACILITY_SCHEMA, FACILITIES_PATH,
                    KAFKA_PACKAGE, DELTA_PACKAGE, KAFKA_BOOTSTRAP, KAFKA_TOPIC,
                    SILVER_CLEAN, GOLD_KPI, CHECKPOINTS, TS_FORMAT)


DELTA_CONFIGS = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}
spark = get_spark("UrgenceNet-Part5-Production",
                   packages=f"{KAFKA_PACKAGE},{DELTA_PACKAGE}",
                   extra_configs=DELTA_CONFIGS)
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", KAFKA_TOPIC)
       .option("startingOffsets", "earliest")
       .option("kafka.group.id", "urgencenet-part5")
       .option("failOnDataLoss", "false")
       .load())

json_value = F.col("value").cast("string")
parsed = (raw
          .select(json_value.alias("json"),
                  F.from_json(json_value, EVENT_SCHEMA,
                              {"timestampFormat": TS_FORMAT}).alias("event"))
          .select("json", "event.*"))

dedup = (parsed.withWatermark("event_time", "10 minutes")
         .dropDuplicates(["visit_id", "status"]))

facilities = (spark.read.schema(FACILITY_SCHEMA)
              .json(FACILITIES_PATH)
              .select("facility_id",
                      F.col("city").alias("facility_city"),
                      "hospital_group", "type"))

enriched = (dedup.join(facilities, "facility_id", "left")
            .withColumn("wait_band",
                        F.when(F.col("wait_minutes").isNull(), F.lit(None))
                         .when(F.col("wait_minutes") < 15, F.lit("court"))
                         .when(F.col("wait_minutes") <= 45, F.lit("moyen"))
                         .otherwise(F.lit("long")))
            .withColumn("date", F.to_date("event_time")))

silver_query = (enriched.writeStream
                .format("parquet")
                .outputMode("append")
                .option("path", SILVER_CLEAN)
                .option("checkpointLocation", f"{CHECKPOINTS}/part5_silver")
                .partitionBy("city", "date")
                .trigger(processingTime="10 seconds")
                .start())

tumbling = (enriched.withWatermark("event_time", "10 minutes")
            .filter(F.col("status").isin("ARRIVED", "CARE_STARTED"))
            .groupBy(F.window("event_time", "10 minutes"),
                     "facility_id", "city", "hospital_group")
            .agg(F.sum(F.when(F.col("status") == "ARRIVED", 1).otherwise(0)).alias("arrived_count"),
                 F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))).alias("avg_wait_minutes")))


def write_gold(batch_df, batch_id):
    if batch_df.limit(1).count() == 0:
        return
    ready = (batch_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "facility_id", "city", "hospital_group", "arrived_count", "avg_wait_minutes")
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_processed_at", F.current_timestamp()))

    if not DeltaTable.isDeltaTable(spark, GOLD_KPI):
        ready.write.format("delta").mode("append").save(GOLD_KPI)
        return

    target = DeltaTable.forPath(spark, GOLD_KPI)
    target.alias("target").merge(
        ready.alias("source"),
        """target.window_start = source.window_start
           AND target.facility_id = source.facility_id
           AND target.city = source.city
           AND target.hospital_group = source.hospital_group"""
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


gold_query = (tumbling.writeStream
              .outputMode("append")
              .option("checkpointLocation", f"{CHECKPOINTS}/part5_gold")
              .trigger(processingTime="10 seconds")
              .foreachBatch(write_gold)
              .start())

sliding = (enriched.withWatermark("event_time", "10 minutes")
           .filter(F.col("status") == "TRIAGED")
           .groupBy(F.window("event_time", "10 minutes", "5 minutes"),
                    "facility_id", "city", "hospital_group")
           .agg(F.count("*").alias("triaged_count"),
                F.sum(F.when(F.col("priority").isin(1, 2), 1).otherwise(0)).alias("priority_1_2_count"))
           .withColumn("priority_1_2_rate",
                       F.round(F.col("priority_1_2_count") / F.col("triaged_count"), 4)))

sliding_query = (sliding.writeStream
                 .format("console")
                 .outputMode("append")
                 .option("truncate", "false")
                 .trigger(processingTime="10 seconds")
                 .start())

session = (enriched.withWatermark("event_time", "10 minutes")
           .filter(F.col("status") == "TRIAGED")
           .groupBy(F.session_window("event_time", "5 minutes"), "desk_id")
           .agg(F.count("*").alias("triaged_count"),
                F.min("event_time").alias("session_start"),
                F.max("event_time").alias("session_end"))
           .withColumn("duration_minutes",
                       (F.unix_timestamp("session_end") - F.unix_timestamp("session_start")) / 60.0))

session_query = (session.writeStream
                 .format("console")
                 .outputMode("append")
                 .option("truncate", "false")
                 .trigger(processingTime="10 seconds")
                 .start())

print("Requetes demarrees :", [q.id for q in spark.streams.active])
print("Silver :", SILVER_CLEAN)
print("Gold Delta :", GOLD_KPI)
print("Checkpoints :", f"{CHECKPOINTS}/part5_silver", f"{CHECKPOINTS}/part5_gold")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    for query in spark.streams.active:
        query.stop()
finally:
    spark.stop()
