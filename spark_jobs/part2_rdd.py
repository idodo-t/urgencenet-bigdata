"""PARTIE 2 - Traitement batch avec SparkCore (RDD) sur urgences_history.jsonl
Lancer :  python /workspace/spark_jobs/part2_rdd.py
Resultats ecrits dans results/part2_results.json (tableaux du rapport) + sortie console (captures).
"""
import json
import time
from common import get_spark, HISTORY_PATH, RESULTS_DIR

spark = get_spark("UrgenceNet-Part2-RDD")
sc = spark.sparkContext
results = {}

# 1. Chargement et parsing : un RDD de dictionnaires Python
t0 = time.perf_counter()
raw = sc.textFile(HISTORY_PATH)                           # transformation lazy (1 partition par bloc)
events = raw.map(lambda line: json.loads(line))           # parse chaque ligne
print("Partitions du RDD brut :", raw.getNumPartitions())

# 2. filter : uniquement les CARE_STARTED (delai d'attente connu)
care = events.filter(lambda e: e["status"] == "CARE_STARTED")

# 3. map + reduceByKey : nombre de prises en charge par ville
care_by_city = care.map(lambda e: (e["city"], 1)).reduceByKey(lambda a, b: a + b)

# 4. delai moyen par ville : (somme, nombre) en un seul passage avec aggregateByKey
sum_count = care.map(lambda e: (e["city"], e["wait_minutes"])).aggregateByKey(
    (0, 0),
    lambda acc, w: (acc[0] + w, acc[1] + 1),               # seqOp : dans une partition
    lambda a, b: (a[0] + b[0], a[1] + b[1]))               # combOp : entre partitions
avg_wait_by_city = sum_count.mapValues(lambda sc_: round(sc_[0] / sc_[1], 2))

# 5. passages par niveau de priorite (evenements TRIAGED)
by_priority = (events.filter(lambda e: e["status"] == "TRIAGED")
               .map(lambda e: (e["priority"], 1))
               .reduceByKey(lambda a, b: a + b))

# 6. top 5 des etablissements par nombre de prises en charge
top5 = (care.map(lambda e: (e["facility_id"], 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(5, key=lambda kv: -kv[1]))           # ACTION

# --- actions : declenchent les jobs
cnt_city = dict(care_by_city.collect())
avg_city = dict(avg_wait_by_city.collect())
prio = dict(by_priority.collect())
t_rdd = time.perf_counter() - t0

print("\n--- Prises en charge et delai moyen par ville ---")
print(f"{'Ville':<12}{'Prises en charge':>18}{'Delai moyen (min)':>20}")
for city in sorted(cnt_city):
    print(f"{city:<12}{cnt_city[city]:>18}{avg_city[city]:>20}")
print("\n--- Passages par niveau de priorite (TRIAGED) ---")
for p in sorted(prio):
    print(f"Priorite {p} : {prio[p]}")
print("\n--- Top 5 etablissements (prises en charge) ---")
for i, (fac, n) in enumerate(top5, 1):
    print(f"{i}. {fac}  {n}")

# 7. Lineage (graphe de dependances) : toDebugString() renvoie des bytes en PySpark
print("\n--- Lineage de avg_wait_by_city (toDebugString) ---")
print(avg_wait_by_city.toDebugString().decode("utf-8"))

# Temps de reference RDD : on rejoue UNIQUEMENT le calcul 'delai moyen par ville' (meme calcul qu'en Partie 3)
def timed_avg_wait():
    t = time.perf_counter()
    r = (sc.textFile(HISTORY_PATH).map(lambda l: json.loads(l))
         .filter(lambda e: e["status"] == "CARE_STARTED")
         .map(lambda e: (e["city"], e["wait_minutes"]))
         .aggregateByKey((0, 0), lambda a, w: (a[0] + w, a[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1]))
         .mapValues(lambda s: s[0] / s[1]).collect())
    return time.perf_counter() - t

runs = [timed_avg_wait() for _ in range(3)]
print(f"\nTemps RDD 'delai moyen par ville' (3 executions) : {[round(x, 2) for x in runs]} s ; mediane = {sorted(runs)[1]:.2f} s")

results.update({
    "care_started_by_city": cnt_city,
    "avg_wait_by_city": avg_city,
    "triaged_by_priority": {str(k): v for k, v in prio.items()},
    "top5_facilities": top5,
    "rdd_avg_wait_runs_s": runs,
    "rdd_avg_wait_median_s": sorted(runs)[1],
    "rdd_full_part2_s": t_rdd,
})
with open(f"{RESULTS_DIR}/part2_results.json", "w", encoding="utf-8") as f:
    json.dump(results, f, ensure_ascii=False, indent=2)
print("Resultats ecrits dans", f"{RESULTS_DIR}/part2_results.json")

print("\n>>> Ouvrez http://localhost:4040 > Jobs > (dernier job) > DAG Visualization pour la capture (stages, shuffle).")
try:
    input("Appuyez sur Entree pour terminer (la Spark UI se ferme avec l'application)...")
except EOFError:
    pass
spark.stop()
