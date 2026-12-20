"""PARTIE 6 - GraphFrames : construction, motifs, degres, composantes et anomalies.

Lancer depuis Jupyter :
  python /workspace/spark_jobs/part6_graphframes.py
"""
import os
from pyspark.sql import functions as F
from graphframes import GraphFrame
from common import (get_spark, GRAPHFRAMES_PACKAGE, SILVER_HISTORY, FACILITIES_PATH,
                    FACILITY_SCHEMA, GRAPH_ANALYSIS, GRAPHFRAMES_METRICS,
                    GRAPHFRAMES_MOTIFS, GRAPHFRAMES_ANOMALIES,
                    GRAPHX_EXPORT_VERTICES, GRAPHX_EXPORT_EDGES, RESULTS_DIR)


spark = get_spark("UrgenceNet-Part6-GraphFrames",
                   packages=GRAPHFRAMES_PACKAGE,
                   extra_configs={
                       "spark.jars.repositories": "https://repos.spark-packages.org"
                   })
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(f"{GRAPH_ANALYSIS}/checkpoints_graphframes")

events = spark.read.parquet(SILVER_HISTORY)
facilities = (spark.read.schema(FACILITY_SCHEMA)
              .json(FACILITIES_PATH)
              .select("facility_id", "name", "city", "hospital_group", "type"))

# --- Sommets : patient, etablissement et service, tous avec id stable prefixe
patient_vertices = (events.filter(F.col("status") == "ARRIVED")
                    .join(facilities.select("facility_id", "hospital_group"),
                          "facility_id", "left")
                    .select("patient_id", "hospital_group")
                    .groupBy("patient_id")
                    .agg(F.first("hospital_group").alias("hospital_group"))
                    .select(F.col("patient_id").alias("id"),
                            F.lit("PATIENT").alias("vertex_type"),
                            "hospital_group"))

facility_vertices = (facilities
                     .select(F.col("facility_id").alias("id"),
                             F.lit("FACILITY").alias("vertex_type"),
                             "hospital_group",
                             F.col("name").alias("label"),
                             "type"))

department_vertices = (events.join(facilities.select("facility_id", "hospital_group"),
                                   "facility_id", "left")
                       .filter(F.col("department").isNotNull())
                       .select("department", "hospital_group")
                       .distinct()
                       .withColumn("id",
                                   F.concat(F.lit("D-"), F.col("hospital_group"),
                                            F.lit("-"), F.col("department")))
                       .select("id", F.lit("DEPARTMENT").alias("vertex_type"),
                               "hospital_group",
                               F.col("department").alias("label")))

vertices = (patient_vertices.unionByName(facility_vertices, allowMissingColumns=True)
            .unionByName(department_vertices, allowMissingColumns=True)
            .dropDuplicates(["id"]))


def edge_columns(df):
    for name in ["visit_id", "patient_id", "event_time", "src_hospital_group",
                 "dst_hospital_group", "src_type", "dst_type", "hospital_group"]:
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None))
    return df.select("src", "dst", "edge_type", "visit_id", "patient_id",
                     "event_time", "src_hospital_group", "dst_hospital_group",
                     "src_type", "dst_type", "hospital_group")


admitted = (events.filter(F.col("status") == "ARRIVED")
            .join(facilities.select("facility_id", "hospital_group"),
                  "facility_id", "left")
            .select(F.col("patient_id").alias("src"),
                    F.col("facility_id").alias("dst"),
                    F.lit("ADMITTED_AT").alias("edge_type"),
                    "visit_id", "patient_id", "event_time",
                    F.lit(None).alias("src_hospital_group"),
                    F.col("hospital_group").alias("dst_hospital_group"),
                    F.lit("PATIENT").alias("src_type"),
                    F.lit("FACILITY").alias("dst_type"),
                    F.col("hospital_group").alias("hospital_group")))

treated = (events.filter(F.col("status") == "CARE_STARTED")
           .join(facilities.select("facility_id", "hospital_group"),
                 "facility_id", "left")
           .filter(F.col("department").isNotNull())
           .withColumn("department_id",
                       F.concat(F.lit("D-"), F.col("hospital_group"),
                                F.lit("-"), F.col("department")))
           .select(F.col("patient_id").alias("src"),
                   F.col("department_id").alias("dst"),
                   F.lit("TREATED_IN").alias("edge_type"),
                   "visit_id", "patient_id", "event_time",
                   F.lit(None).alias("src_hospital_group"),
                   F.col("hospital_group").alias("dst_hospital_group"),
                   F.lit("PATIENT").alias("src_type"),
                   F.lit("DEPARTMENT").alias("dst_type"),
                   F.col("hospital_group").alias("hospital_group")))

has_department = (events.filter(F.col("department").isNotNull())
                  .join(facilities.select("facility_id", "hospital_group"),
                        "facility_id", "left")
                  .withColumn("department_id",
                              F.concat(F.lit("D-"), F.col("hospital_group"),
                                       F.lit("-"), F.col("department")))
                  .select(F.col("facility_id").alias("src"),
                          F.col("department_id").alias("dst"),
                          F.lit("HAS_DEPARTMENT").alias("edge_type"),
                          F.lit(None).alias("visit_id"),
                          F.lit(None).alias("patient_id"),
                          F.lit(None).alias("event_time"),
                          F.col("hospital_group").alias("src_hospital_group"),
                          F.col("hospital_group").alias("dst_hospital_group"),
                          F.lit("FACILITY").alias("src_type"),
                          F.lit("DEPARTMENT").alias("dst_type"),
                          F.col("hospital_group").alias("hospital_group"))
                  .dropDuplicates(["src", "dst", "edge_type"]))

src_fac = (facilities.select(
    F.col("facility_id").alias("src_facility_id"),
    F.col("hospital_group").alias("src_hospital_group"),
    F.col("type").alias("src_type")))
dst_fac = (facilities.select(
    F.col("facility_id").alias("dst_facility_id"),
    F.col("hospital_group").alias("dst_hospital_group"),
    F.col("type").alias("dst_type")))

transfers = (events.filter(F.col("status") == "TRANSFERRED")
             .join(src_fac, F.col("facility_id") == F.col("src_facility_id"), "left")
             .join(dst_fac, F.col("transfer_to") == F.col("dst_facility_id"), "left")
             .select(F.col("facility_id").alias("src"),
                     F.col("transfer_to").alias("dst"),
                     F.lit("TRANSFERRED_TO").alias("edge_type"),
                     "visit_id", "patient_id", "event_time",
                     "src_hospital_group", "dst_hospital_group",
                     "src_type", "dst_type",
                     F.col("src_hospital_group").alias("hospital_group")))

edges = (edge_columns(admitted)
         .unionByName(edge_columns(treated))
         .unionByName(edge_columns(has_department))
         .unionByName(edge_columns(transfers))
         .dropDuplicates(["src", "dst", "edge_type", "visit_id", "event_time"]))

graph = GraphFrame(vertices, edges)
print("Sommets :", vertices.count(), "Arêtes :", edges.count())
print("Sommets par groupe et type :")
vertices.groupBy("hospital_group", "vertex_type").count().orderBy(
    "hospital_group", "vertex_type").show(100, truncate=False)
print("Aretes par groupe source et type :")
edges.groupBy("hospital_group", "edge_type").count().orderBy(
    "hospital_group", "edge_type").show(100, truncate=False)

# --- Motifs GraphFrames
chain = (graph.find("(a)-[e1]->(b); (b)-[e2]->(c)")
         .filter((F.col("e1.edge_type") == "TRANSFERRED_TO") &
                 (F.col("e2.edge_type") == "TRANSFERRED_TO") &
                 (F.col("a.id") != F.col("c.id")))
         .select(F.col("a.id").alias("src"), F.col("b.id").alias("mid"),
                 F.col("c.id").alias("dst"),
                 F.col("e1.visit_id").alias("visit_id"),
                 F.col("e1.patient_id").alias("patient_id"),
                 F.col("e1.src_hospital_group").alias("hospital_group"),
                 F.col("e1.event_time").alias("first_event_time"),
                 F.col("e2.event_time").alias("second_event_time")))

loop = (graph.find("(a)-[e1]->(b); (b)-[e2]->(a)")
        .filter((F.col("e1.edge_type") == "TRANSFERRED_TO") &
                (F.col("e2.edge_type") == "TRANSFERRED_TO") &
                (F.col("a.id") != F.col("b.id")))
        .select(F.col("a.id").alias("src"), F.col("b.id").alias("dst"),
                F.col("e1.visit_id").alias("visit_id"),
                F.col("e1.patient_id").alias("patient_id"),
                F.col("e1.src_hospital_group").alias("hospital_group")))

multi_facility = (graph.find("(p)-[e1]->(f1); (p)-[e2]->(f2)")
                  .filter((F.col("e1.edge_type") == "ADMITTED_AT") &
                          (F.col("e2.edge_type") == "ADMITTED_AT") &
                          (F.col("f1.id") != F.col("f2.id")))
                  .select(F.col("p.id").alias("patient_id"),
                          F.col("f1.id").alias("facility_1"),
                          F.col("f2.id").alias("facility_2"),
                          F.col("e1.hospital_group").alias("hospital_group")))

chain.write.mode("overwrite").partitionBy("hospital_group").parquet(
    f"{GRAPHFRAMES_MOTIFS}/transfer_chains")
loop.write.mode("overwrite").partitionBy("hospital_group").parquet(
    f"{GRAPHFRAMES_MOTIFS}/transfer_loops")
multi_facility.write.mode("overwrite").partitionBy("hospital_group").parquet(
    f"{GRAPHFRAMES_MOTIFS}/multi_facility")

# --- Degres et composantes connexes sur le sous-graphe etablissements -> etablissements
transfer_edges = edges.filter(F.col("edge_type") == "TRANSFERRED_TO")
intra_group_transfer_edges = transfer_edges.filter(
    F.col("src_hospital_group") == F.col("dst_hospital_group"))
print("Transferts par groupe source, groupe destination et type destination :")
transfer_edges.groupBy("src_hospital_group", "dst_hospital_group", "dst_type").count().orderBy(
    "src_hospital_group", "dst_hospital_group", "dst_type").show(100, truncate=False)

# GraphX construit les degres et composantes sur un sous-graphe par groupe.
facility_graph = GraphFrame(facility_vertices, intra_group_transfer_edges)
in_degrees = facility_graph.inDegrees
out_degrees = facility_graph.outDegrees
components = facility_graph.connectedComponents().select("id", "component")

facility_metrics = (facility_vertices.select("id", "hospital_group")
                    .join(in_degrees, "id", "left")
                    .join(out_degrees, "id", "left")
                    .join(components, "id", "left")
                    .fillna({"inDegree": 0, "outDegree": 0})
                    .withColumn("degree", F.col("inDegree") + F.col("outDegree"))
                    .withColumnRenamed("id", "facility_id")
                    .select("facility_id", "hospital_group", "inDegree", "outDegree",
                            "degree", "component"))

facility_metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(
    GRAPHFRAMES_METRICS)

# --- Controle de coherence et regles d'alerte
facility_ids = facilities.select(F.col("facility_id").alias("id"))
missing_source = transfer_edges.join(facility_ids,
                                     transfer_edges.src == facility_ids.id,
                                     "left_anti")
missing_destination = transfer_edges.join(facility_ids,
                                          transfer_edges.dst == facility_ids.id,
                                          "left_anti")
self_transfer = transfer_edges.filter(F.col("src") == F.col("dst"))
invalid_cross = transfer_edges.filter(
    (F.col("src_hospital_group") != F.col("dst_hospital_group")) &
    (F.col("dst_type") != "CHU"))

high_transfer_counts = (transfer_edges.groupBy("patient_id")
                        .agg(F.count("*").alias("transfer_count"))
                        .filter(F.col("transfer_count") >= 4))
high_transfer_patients = (high_transfer_counts
                          .join(transfer_edges.select("patient_id", "src_hospital_group").distinct(),
                                "patient_id", "inner")
                          .select(F.lit("TRANSFER_COUNT>=4").alias("rule"),
                                  F.col("patient_id").alias("record_id"),
                                  F.concat(F.lit("transferts="),
                                           F.col("transfer_count")).alias("details"),
                                  F.col("src_hospital_group").alias("hospital_group")))

received = (transfer_edges.groupBy("dst", "dst_hospital_group")
            .agg(F.count("*").alias("received_count")))
group_total = (transfer_edges.groupBy("dst_hospital_group")
               .agg(F.count("*").alias("group_received_total")))
high_received = (received.join(group_total, "dst_hospital_group", "inner")
                 .withColumn("received_share",
                             F.col("received_count") / F.col("group_received_total"))
                 .filter((F.col("received_share") >= 0.25) &
                         (F.col("received_count") >= 5))
                 .select(F.lit("RECEIVED_SHARE>=0.25").alias("rule"),
                         F.col("dst").alias("record_id"),
                         F.concat(F.lit("part="),
                                  F.round("received_share", 4),
                                  F.lit(", reçus="),
                                  F.col("received_count")).alias("details"),
                         F.col("dst_hospital_group").alias("hospital_group")))

loop_alerts = (loop.select(F.lit("TRANSFER_LOOP").alias("rule"),
                           F.col("visit_id").alias("record_id"),
                           F.concat(F.col("src"), F.lit(" -> "), F.col("dst"),
                                    F.lit(" -> "), F.col("src")).alias("details"),
                           "hospital_group"))

invalid_alerts = (invalid_cross.select(
    F.when(F.col("src") == F.col("dst"), F.lit("SELF_TRANSFER"))
     .otherwise(F.lit("CROSS_GROUP_DEST_NOT_CHU")).alias("rule"),
    F.col("visit_id").alias("record_id"),
    F.concat(F.col("src"), F.lit(" -> "), F.col("dst")).alias("details"),
    F.col("src_hospital_group").alias("hospital_group")))
self_alerts = (self_transfer.select(
    F.lit("SELF_TRANSFER").alias("rule"),
    F.col("visit_id").alias("record_id"),
    F.concat(F.col("src"), F.lit(" -> "), F.col("dst")).alias("details"),
    F.col("src_hospital_group").alias("hospital_group")))

missing_alerts = (missing_source.select(
    F.lit("MISSING_SOURCE").alias("rule"),
    F.col("visit_id").alias("record_id"),
    F.col("src").alias("details"),
    F.col("src_hospital_group").alias("hospital_group"))
    .unionByName(missing_destination.select(
        F.lit("MISSING_DESTINATION").alias("rule"),
        F.col("visit_id").alias("record_id"),
        F.col("dst").alias("details"),
        F.col("dst_hospital_group").alias("hospital_group"))))

anomalies = (high_transfer_patients.unionByName(high_received)
             .unionByName(loop_alerts)
             .unionByName(invalid_alerts)
             .unionByName(self_alerts)
             .unionByName(missing_alerts))
anomalies.write.mode("overwrite").partitionBy("hospital_group").parquet(
    GRAPHFRAMES_ANOMALIES)

print("Controles :")
print("  source manquante :", missing_source.count())
print("  destination manquante :", missing_destination.count())
print("  boucle vers soi :", self_transfer.count())
print("  transfert inter-groupe vers non-CHU :", invalid_cross.count())

# --- Tables identiques pour GraphX
vertices.select("id", "vertex_type", "hospital_group").write.mode("overwrite").partitionBy(
    "hospital_group").parquet(GRAPHX_EXPORT_VERTICES)
edges.select("src", "dst", "edge_type", "visit_id", "patient_id", "event_time",
             "src_hospital_group", "dst_hospital_group", "src_type", "dst_type",
             "hospital_group").write.mode("overwrite").partitionBy(
                 "hospital_group").parquet(GRAPHX_EXPORT_EDGES)

# --- Visualisation du sous-graphe (NetworkX + Matplotlib)
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx

top_edges = (transfer_edges.groupBy("src", "dst")
             .agg(F.count("*").alias("weight"))
             .orderBy(F.desc("weight"))
             .limit(80).collect())
network = nx.DiGraph()
for row in top_edges:
    network.add_edge(row["src"], row["dst"], weight=row["weight"])
plt.figure(figsize=(12, 8))
pos = nx.spring_layout(network, seed=42)
nx.draw_networkx(network, pos, node_size=450, font_size=8,
                 edge_color="gray", arrows=True)
plt.axis("off")
os.makedirs(RESULTS_DIR, exist_ok=True)
plt.savefig(f"{RESULTS_DIR}/graph_subgraph.png", dpi=160, bbox_inches="tight")
plt.close()

print("Exports :", GRAPHFRAMES_METRICS, GRAPHX_EXPORT_VERTICES, GRAPHX_EXPORT_EDGES)
print("Visualisation :", f"{RESULTS_DIR}/graph_subgraph.png")
spark.stop()
