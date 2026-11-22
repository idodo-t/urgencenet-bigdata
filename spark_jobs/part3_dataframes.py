"""PARTIE 3 - Spark SQL et DataFrames
Lancer :  python /workspace/spark_jobs/part3_dataframes.py | tee /workspace/results/part3_console.log
Produit : Parquet partitionne par ville dans lake/silver/urgences_history/, results/part3_results.json,
          results/explain_join.txt (plans de la jointure).
"""
import json
import os
import time
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from common import (get_spark, EVENT_SCHEMA, FACILITY_SCHEMA, HISTORY_PATH, FACILITIES_PATH,
                    SILVER_HISTORY, TS_FORMAT, RESULTS_DIR)

spark = get_spark("UrgenceNet-Part3-DataFrames")
results = {}


def median_time(fn, runs=3):
    """Execute fn() 'runs' fois, retourne la liste des durees et la mediane."""
    ts = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t)
    return [round(x, 3) for x in ts], round(sorted(ts)[len(ts) // 2], 3)


# ---------------------------------------------------------------- 1. Lecture avec schema explicite
events = (spark.read.schema(EVENT_SCHEMA)
          .option("timestampFormat", TS_FORMAT)
          .json(HISTORY_PATH))
facilities = spark.read.schema(FACILITY_SCHEMA).json(FACILITIES_PATH)
print("Schema events :"); events.printSchema()
n_events = events.count()
print(f"Evenements lus : {n_events} | etablissements : {facilities.count()}")
results["n_events_raw"] = n_events

# ---------------------------------------------------------------- 2. Delai moyen par ville : DataFrame puis SQL
def df_avg_wait():
    return (events.filter(F.col("status") == "CARE_STARTED")
            .groupBy("city")
            .agg(F.count("*").alias("prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("delai_moyen"))
            .orderBy("city"))

print("\n--- API DataFrame : delai moyen par ville ---")
df_avg_wait().show()

events.createOrReplaceTempView("urgences")
facilities.createOrReplaceTempView("facilities")
sql_avg = spark.sql("""
    SELECT city, COUNT(*) AS prises_en_charge, ROUND(AVG(wait_minutes), 2) AS delai_moyen
    FROM urgences
    WHERE status = 'CARE_STARTED'
    GROUP BY city
    ORDER BY city
""")
print("--- Spark SQL : meme resultat ---")
sql_avg.show()
results["avg_wait_by_city"] = {r["city"]: r["delai_moyen"] for r in df_avg_wait().collect()}
results["care_by_city"] = {r["city"]: r["prises_en_charge"] for r in df_avg_wait().collect()}

df_runs, df_median = median_time(lambda: df_avg_wait().collect())
results["df_avg_wait_runs_s"], results["df_avg_wait_median_s"] = df_runs, df_median

# ---------------------------------------------------------------- 3. Jointure avec le referentiel
care = events.filter(F.col("status") == "CARE_STARTED")
joined = care.join(facilities.select("facility_id", "type", "hospital_group"), on="facility_id", how="left")
by_type_city = (joined.groupBy("type", "city")
                .agg(F.count("*").alias("prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("delai_moyen"))
                .orderBy("city", "type"))
print("--- Prises en charge et delai moyen par type d'etablissement et par ville ---")
by_type_city.show(30, truncate=False)
results["by_type_city"] = [r.asDict() for r in by_type_city.collect()]
orphans = care.join(facilities, "facility_id", "left_anti").count()
print("Evenements sans etablissement correspondant :", orphans)
results["orphan_events"] = orphans

# ---------------------------------------------------------------- 4. UDF wait_band vs when/otherwise
def wait_band_py(w):
    if w is None:
        return None
    if w < 15:
        return "court"
    if w <= 45:
        return "moyen"
    return "long"

wait_band_udf = F.udf(wait_band_py, StringType())

def with_udf():
    return care.withColumn("wait_band", wait_band_udf("wait_minutes")).groupBy("wait_band").count()

def without_udf():
    return (care.withColumn("wait_band",
                            F.when(F.col("wait_minutes").isNull(), None)
                            .when(F.col("wait_minutes") < 15, "court")
                            .when(F.col("wait_minutes") <= 45, "moyen")
                            .otherwise("long"))
            .groupBy("wait_band").count())

print("--- wait_band avec UDF ---");  with_udf().orderBy("wait_band").show()
print("--- wait_band sans UDF (when/otherwise) ---"); without_udf().orderBy("wait_band").show()
a = {r["wait_band"]: r["count"] for r in with_udf().collect()}
b = {r["wait_band"]: r["count"] for r in without_udf().collect()}
print("Resultats identiques :", a == b)
udf_runs, udf_med = median_time(lambda: with_udf().collect())
native_runs, native_med = median_time(lambda: without_udf().collect())
print(f"UDF Python : {udf_runs} (mediane {udf_med}s) | when/otherwise : {native_runs} (mediane {native_med}s)")
print("Plan avec UDF (cherchez BatchEvalPython) :"); with_udf().explain()
print("Plan sans UDF :"); without_udf().explain()
results.update({"wait_band_counts": b, "udf_runs_s": udf_runs, "udf_median_s": udf_med,
                "native_runs_s": native_runs, "native_median_s": native_med})

# ---------------------------------------------------------------- 5. Auto-jointure ARRIVED x CARE_STARTED
# On deduplique d'abord (visit_id, status) : sinon un doublon multiplierait les lignes de la jointure.
dedup_for_join = events.dropDuplicates(["visit_id", "status"])
arrived = dedup_for_join.filter(F.col("status") == "ARRIVED").select("visit_id", F.col("event_time").alias("t_arrived"))
started = (dedup_for_join.filter(F.col("status") == "CARE_STARTED")
           .select("visit_id", F.col("event_time").alias("t_care"), "wait_minutes"))
sj = (arrived.join(started, "visit_id", "inner")
      .withColumn("wait_recalc", (F.unix_timestamp("t_care") - F.unix_timestamp("t_arrived")) / 60.0)
      .withColumn("ecart", F.abs(F.col("wait_recalc") - F.col("wait_minutes"))))
n_pairs = sj.count()
n_incoh = sj.filter(F.col("ecart") > 1.0).count()           # tolerance 1 minute
print(f"Auto-jointure : {n_pairs} passages avec ARRIVED et CARE_STARTED ; ecart > 1 min : {n_incoh}")
sj.select("visit_id", "t_arrived", "t_care", "wait_minutes", "wait_recalc", "ecart").show(5, truncate=False)
n_care_unique = dedup_for_join.filter(F.col("status") == "CARE_STARTED").count()
print(f"CARE_STARTED uniques : {n_care_unique} -> sans ARRIVED correspondant : {n_care_unique - n_pairs}")
results.update({"selfjoin_pairs": n_pairs, "selfjoin_incoherent": n_incoh,
                "care_without_arrived": n_care_unique - n_pairs})

# Variante par fonction de fenetre (meme resultat sans jointure)
from pyspark.sql.window import Window
w = Window.partitionBy("visit_id").orderBy("event_time")
win = (dedup_for_join.filter(F.col("status").isin("ARRIVED", "CARE_STARTED"))
       .withColumn("prev_status", F.lag("status").over(w))
       .withColumn("prev_time", F.lag("event_time").over(w))
       .filter((F.col("status") == "CARE_STARTED") & (F.col("prev_status") == "ARRIVED"))
       .withColumn("wait_recalc", (F.unix_timestamp("event_time") - F.unix_timestamp("prev_time")) / 60.0))
print("Variante fenetre (lag) - passages :", win.count())

# ---------------------------------------------------------------- 6. Dedoublonnage + ecriture Parquet partitionne
before = events.count()
clean = events.dropDuplicates(["visit_id", "status"])
after = clean.count()
print(f"Dedoublonnage : avant = {before}, apres = {after}, doublons supprimes = {before - after} "
      f"({(before - after) / before:.2%})")
results.update({"count_before_dedup": before, "count_after_dedup": after})
(clean.write.mode("overwrite").partitionBy("city").parquet(SILVER_HISTORY))
print("Ecrit :", SILVER_HISTORY, "(partitionne par city)")
print("Relecture Parquet :", spark.read.parquet(SILVER_HISTORY).count(), "lignes")

# ---------------------------------------------------------------- 7. explain(True) sur la jointure
print("\n===== explain(True) : jointure evenements x referentiel (broadcast automatique) =====")
j = care.join(facilities, "facility_id")
j.explain(True)
plan_default = j._jdf.queryExecution().toString()

print("\n===== meme jointure avec autoBroadcastJoinThreshold = -1 (force SortMergeJoin) =====")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
j2 = care.join(facilities, "facility_id")
j2.explain(True)
plan_smj = j2._jdf.queryExecution().toString()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

with open(f"{RESULTS_DIR}/explain_join.txt", "w", encoding="utf-8") as f:
    f.write("##### PLAN PAR DEFAUT (BroadcastHashJoin attendu)\n" + plan_default +
            "\n\n##### PLAN avec broadcast desactive (SortMergeJoin attendu)\n" + plan_smj)
results["join_strategy_default_is_broadcast"] = "BroadcastHashJoin" in plan_default
results["join_strategy_disabled_is_smj"] = "SortMergeJoin" in plan_smj

# ---------------------------------------------------------------- 8. Comparaison RDD vs DataFrame
p2 = f"{RESULTS_DIR}/part2_results.json"
if os.path.exists(p2):
    rdd_med = json.load(open(p2))["rdd_avg_wait_median_s"]
    results["rdd_avg_wait_median_s"] = rdd_med
    print(f"\nRDD : {rdd_med:.2f} s | DataFrame : {df_median:.2f} s | rapport RDD/DF = {rdd_med / df_median:.1f}x")
else:
    print("\n(part2_results.json absent : lancez d'abord part2_rdd.py pour comparer RDD et DataFrame)")

with open(f"{RESULTS_DIR}/part3_results.json", "w", encoding="utf-8") as f:
    json.dump(results, f, ensure_ascii=False, indent=2, default=str)
print("Resultats ecrits dans", f"{RESULTS_DIR}/part3_results.json")
print(">>> Capturez http://localhost:4040 (onglets Jobs/Stages/SQL) avant de fermer.")
try:
    input("Entree pour terminer...")
except EOFError:
    pass
spark.stop()
