"""PARTIE 1 - Verification du cluster : version, master, appName, parallelisme, workers actifs.
Lancer :  python /workspace/spark_jobs/part1_cluster.py
"""
import json
import urllib.request
from common import get_spark

spark = get_spark("UrgenceNet-Part1-Cluster")
sc = spark.sparkContext

print("=" * 60)
print("Version de Spark          :", spark.version)
print("Master                    :", sc.master)
print("appName                   :", sc.appName)
print("Cores disponibles         :", sc.defaultParallelism, "(sc.defaultParallelism)")
print("Application ID            :", sc.applicationId)
print("Spark UI (driver)         :", sc.uiWebUrl)

# Preuve : 2 workers ALIVE d'apres l'API JSON du Master (meme info que http://localhost:8080)
try:
    with urllib.request.urlopen("http://spark-master:8080/json/", timeout=10) as r:
        info = json.load(r)
    alive = [w for w in info["workers"] if w["state"] == "ALIVE"]
    print(f"Workers ALIVE             : {len(alive)}")
    for w in alive:
        print(f"   - {w['id']}  cores={w['cores']}  memoire={w['memory']} Mo")
except Exception as e:  # le Master n'expose pas toujours l'API depuis le reseau du driver
    print("API Master non joignable :", e)

# Mini-job pour voir les executors travailler (visible dans Spark UI > Executors)
n = sc.parallelize(range(1_000_000), 8).map(lambda x: x % 7).filter(lambda x: x == 3).count()
print("Job de test (8 partitions) :", n)
print("=" * 60)
input_msg = "Gardez la session ouverte pour capturer http://localhost:4040 et http://localhost:8080 puis Entree..."
try:
    input(input_msg)
except EOFError:
    pass
spark.stop()
