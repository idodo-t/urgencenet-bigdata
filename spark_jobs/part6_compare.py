"""Compare les degres GraphFrames et GraphX sur les memes etablissements."""
from pyspark.sql import functions as F
from common import (get_spark, GRAPHFRAMES_METRICS, GRAPHX_METRICS,
                    GRAPH_COMPARISON)


spark = get_spark("UrgenceNet-Part6-Compare")
gf = (spark.read.parquet(GRAPHFRAMES_METRICS)
      .select(F.col("facility_id"),
              F.col("inDegree").alias("gf_in_degree"),
              F.col("outDegree").alias("gf_out_degree"),
              F.col("degree").alias("gf_degree"),
              F.col("component").alias("gf_component"),
              F.col("hospital_group")))
gx = (spark.read.parquet(GRAPHX_METRICS)
      .select(F.col("facility_id"),
              F.col("in_degree").alias("gx_in_degree"),
              F.col("out_degree").alias("gx_out_degree"),
              F.col("degree").alias("gx_degree"),
              F.col("component").alias("gx_component")))

comparison = (gf.join(gx, "facility_id", "inner")
              .withColumn("in_degree_equal",
                          F.col("gf_in_degree") == F.col("gx_in_degree"))
              .withColumn("out_degree_equal",
                          F.col("gf_out_degree") == F.col("gx_out_degree"))
              .withColumn("degree_equal",
                          F.col("gf_degree") == F.col("gx_degree")))

comparison.write.mode("overwrite").partitionBy("hospital_group").parquet(
    GRAPH_COMPARISON)
comparison.orderBy("facility_id").show(40, truncate=False)
print("Etablissements compares :", comparison.count())
for metric in ("in_degree_equal", "out_degree_equal", "degree_equal"):
    print(f"Etablissements avec ecart ({metric}) :",
          comparison.filter(~F.col(metric)).count())
spark.stop()
