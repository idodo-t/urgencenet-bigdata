# UrgenceNet.ma — Pipeline Big Data (Écosystème Big Data 2, EMSI 5IASD)

Pipeline Big Data pour un réseau hospitalier fictif de 40 établissements : Kafka → Spark → MinIO (Bronze/Silver/Gold) → GraphX/GraphFrames.
Ce dépôt correspond au **Jalon 1 (Parties 1, 2, 3 — batch)**. Les Parties 4 à 6 seront ajoutées au Jalon 2.

Auteur : Dodo Tahirou Abdoul Salam (5IASD6)

## Versions

| Composant | Version |
|---|---|
| Spark | 3.5.1 (Scala 2.12, Java 17), mode standalone : 1 Master + 2 Workers |
| Python / PySpark | Python 3 de l'image `apache/spark:3.5.1-…-python3`, PySpark 3.5.1 |
| Kafka | 3.7.0 (image `apache/kafka`, mode KRaft, sans ZooKeeper) |
| MinIO | `scnd/minio-mirror` (copie de l'image officielle MinIO 2025-09-07, S3), connecteur `hadoop-aws 3.3.4` + `aws-java-sdk-bundle 1.12.262` |

## Arborescence

```
docker-compose.yml        Kafka, Spark Master + 2 Workers, MinIO, Jupyter (driver)
docker/spark/Dockerfile   Image commune Spark + JupyterLab + jars S3A
producer.py               Générateur (facilities / historique / flux Kafka)
reference_check.py        Contrôle indépendant en Python pur (valeurs attendues)
spark_jobs/common.py      SparkSession, accès MinIO, schémas explicites
spark_jobs/part1_cluster.py   Partie 1
spark_jobs/part2_rdd.py       Partie 2 (RDD)
spark_jobs/part3_dataframes.py Partie 3 (DataFrames, SQL, Catalyst)
data/                     facilities.json (40 lignes, JSON Lines) et urgences_history.jsonl
results/                  Sorties JSON/plans produits par les scripts
```

## Lancer le projet (Jalon 1)

```bash
# 1. Générer les données (graine fixe = résultats reproductibles)
python3 producer.py --mode facilities
python3 producer.py --mode file --n 50000

# 2. Démarrer l'environnement (le premier build télécharge ~1 Go)
docker compose up -d --build

# 3. (Re)déposer les données dans MinIO si elles ont été générées après le démarrage
docker compose up minio-init

# 4. Vérifier : Spark Master http://localhost:8080 (2 Workers ALIVE), MinIO http://localhost:9001 (minioadmin/minioadmin)
docker compose run --rm minio-init     # re-depose les donnees et affiche mc ls --recursive local/lake/

# 5. Exécuter les parties depuis le conteneur Jupyter (driver). Depuis PowerShell, définir d'abord :
function runspark($f) { docker compose exec jupyter sh -c "PYTHONPATH=/opt/spark/python:`$(ls /opt/spark/python/lib/py4j-*-src.zip) python3 /workspace/spark_jobs/$f" }
runspark part1_cluster.py
runspark part2_rdd.py        # terminer le script précédent (Entrée) avant : il occupe les 4 coeurs
runspark part3_dataframes.py
```

Chaque script attend une touche (Entrée) à la fin pour laisser la Spark UI (http://localhost:4040) ouverte : c'est le moment de faire les captures (DAG, stages, onglet SQL).
Topic Kafka (créé automatiquement par `kafka-init`) : `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic urgences`.

## Vérifier les résultats

`python3 reference_check.py` recalcule en Python pur les tableaux attendus (villes, priorités, top 5, doublons, cohérence) et les écrit dans `results/reference_values.json`. Les sorties Spark doivent coïncider. Écarts attendus et normaux : la Partie 2 travaille sur les données **brutes** (doublons inclus, ~2 %), la Partie 3 compare avant/après `dropDuplicates`.

## Preuves à capturer pour le rapport

- Spark Master UI : 2 Workers actifs · console MinIO : bucket `lake`
- Spark UI : DAG et stages (Parties 2 et 3) · sortie `explain(True)` (`results/explain_join.txt`)
- `mc ls --recursive local/lake/` (silver/urgences_history partitionné par `city`)

## Notes

- `facilities.json` est au format JSON Lines (un objet par ligne), lu avec un schéma explicite. Il est déposé dans `lake/bronze/reference/`.
- Les fonctions Python passées aux workers (lambdas, UDF) sont définies dans le script lancé, jamais importées depuis `common.py`, pour être sérialisées correctement.
- Données entièrement synthétiques ; identifiants patients pseudonymisés ; analyse pédagogique, pas de recommandation médicale.
