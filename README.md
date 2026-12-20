# UrgenceNet.ma 

Etudiant : Abdoul Salam DODO TAHIROU 5IASD6-G2 EMSI Rabat

Pipeline Big Data pour un réseau hospitalier fictif de 40 établissements : Kafka → Spark → MinIO (Bronze/Silver/Gold) → GraphX/GraphFrames.
Ce dépôt couvre les **six parties** : batch (1 à 3), streaming/production (4 à 5)
et analyse de graphes (6).

Auteur : Dodo Tahirou Abdoul Salam (5IASD6)

## Versions

| Composant | Version |
|---|---|
| Spark | 3.5.1 (Scala 2.12, Java 17), mode standalone : 1 Master + 2 Workers |
| Python / PySpark | Python 3 de l'image `apache/spark:3.5.1-…-python3`, PySpark 3.5.1 |
| Kafka | 3.7.0 (image `apache/kafka`, mode KRaft, sans ZooKeeper) |
| MinIO | `scnd/minio-mirror` (copie de l'image officielle MinIO 2025-09-07, S3), connecteur `hadoop-aws 3.3.4` + `aws-java-sdk-bundle 1.12.262` |
| Delta Lake | `delta-spark_2.12` 3.2.1, compatible Spark 3.5.x |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` |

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
spark_jobs/part4_streaming.py  Partie 4 (Kafka -> console + Bronze)
spark_jobs/part5_pipeline.py   Partie 5 (Silver, fenetres, Delta Gold)
spark_jobs/part6_graphframes.py Partie 6 (GraphFrames, anomalies, exports)
spark_jobs/part6_compare.py    Comparaison des degres GraphFrames / GraphX
scala_jobs/graphx_analysis.scala Partie 6 (GraphX Scala)
data/                     facilities.json (40 lignes, JSON Lines) et urgences_history.jsonl
results/                  Sorties JSON/plans produits par les scripts
```

## Lancer le projet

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

Chaque script attend une touche (Entrée) à la fin pour laisser la Spark UI (http://localhost:4041) ouverte : c'est le moment de faire les captures (DAG, stages, onglet SQL).
Topic Kafka (créé automatiquement par `kafka-init`) : `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic urgences`.

## Jalon 2 : streaming, production et graphes

Depuis un autre terminal, lancer le producteur Kafka :

```bash
python3 producer.py --mode kafka --rate 20
```

Puis lancer les scripts depuis Jupyter :

```bash
runspark part4_streaming.py
runspark part5_pipeline.py
runspark part6_graphframes.py
```

Les scripts Partie 4 et 5 utilisent les packages Maven resolves automatiquement
par Spark (`spark-sql-kafka-0-10_2.12:3.5.1` et `delta-spark_2.12:3.2.1`).
Le script GraphFrames utilise `graphframes:graphframes:0.8.4-spark3.5-s_2.12`
depuis `repos.spark-packages.org` et le wrapper Python `graphframes==0.6`, installe
dans l'image Docker. Le jar seul ne rend pas `from graphframes import GraphFrame`
disponible en Python.

Pour GraphX, lancer le script Scala dans le conteneur Jupyter :

```bash
docker compose exec jupyter sh -c \
  "/opt/spark/bin/spark-shell --master spark://spark-master:7077 \
   --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
   --conf spark.hadoop.fs.s3a.access.key=minioadmin \
   --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
   --conf spark.hadoop.fs.s3a.path.style.access=true \
   -i /workspace/scala_jobs/graphx_analysis.scala"
```

Les degres GraphFrames et GraphX sont calcules sur les transferts internes au meme
groupe hospitalier, pour comparer le meme sous-graphe. GraphX regroupe les arretes
par paire et conserve le nombre de transferts comme poids; ses degres sont donc
ponderes pour correspondre au nombre d'evenements compte par GraphFrames. Les
transferts inter-groupes sont controles et analyses separement.

Une fois les sorties GraphFrames et GraphX disponibles, comparer les degres :

```bash
runspark part6_compare.py
```

### Reprise Kafka et preuves

La Partie 5 conserve les checkpoints sous `s3a://lake/checkpoints/part5_silver`
et `part5_gold`. Spark Structured Streaming conserve ses offsets dans ces checkpoints
(`offsets/`), pas dans les offsets valides d'un consumer group Kafka. Les requetes
Silver, Gold, sliding et session restent ainsi independantes. La preuve de reprise est
la reprise du checkpoint et ses fichiers `offsets/` et `commits/`. La commande suivante
inspecte les groupes Kafka qui ont des offsets commis :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --list
```

Pour afficher la table Delta Gold et son historique :

```bash
docker compose exec jupyter sh -c \
  "/opt/spark/bin/spark-sql --master spark://spark-master:7077 \
   --packages io.delta:delta-spark_2.12:3.2.1 \
   --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
   --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
   --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
   --conf spark.hadoop.fs.s3a.access.key=minioadmin \
   --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
   --conf spark.hadoop.fs.s3a.path.style.access=true \
   -e \"DESCRIBE HISTORY delta.\`s3a://lake/gold/kpi_facility_10min/\`\""
```

## Vérifier les résultats

`python3 reference_check.py` recalcule en Python pur les tableaux attendus (villes, priorités, top 5, doublons, cohérence) et les écrit dans `results/reference_values.json`. Les sorties Spark doivent coïncider. Écarts attendus et normaux : la Partie 2 travaille sur les données **brutes** (doublons inclus, ~2 %), la Partie 3 compare avant/après `dropDuplicates`.

## Preuves à capturer pour le rapport

- Spark Master UI : 2 Workers actifs · console MinIO : bucket `lake`
- Spark UI : DAG et stages (Parties 2 et 3) · sortie `explain(True)` (`results/explain_join.txt`)
- `mc ls --recursive local/lake/` (silver/urgences_history partitionné par `city`)
- `mc ls --recursive local/lake/` (bronze, silver, gold)
- Console des micro-batches Partie 4 et sorties des fenetres Partie 5
- `DESCRIBE HISTORY` sur `lake/gold/kpi_facility_10min`
- `kafka-consumer-groups.sh --list` et les checkpoints Structured Streaming
- GraphFrames : sommets, arêtes, motifs, degres, composantes et anomalies
- GraphX : degres, composantes, PageRank pondéré par groupe
- Comparaison GraphFrames / GraphX et visualisation `results/graph_subgraph.png`

## Notes

- `facilities.json` est au format JSON Lines (un objet par ligne), lu avec un schéma explicite. Il est déposé dans `lake/bronze/reference/`.
- Les fonctions Python passées aux workers (lambdas, UDF) sont définies dans le script lancé, jamais importées depuis `common.py`, pour être sérialisées correctement.
- Les requetes streaming sont arretees avec Ctrl+C ; les checkpoints permettent de reprendre au dernier offset.
- Le sink Delta Gold utilise un MERGE par cle de fenetre afin d'eviter les doublons lors d'un replay.
- GraphFrames est execute en PySpark ; GraphX est execute en Scala dans `spark-shell`.
- Données entièrement synthétiques ; identifiants patients pseudonymisés ; analyse pédagogique, pas de recommandation médicale.

## Livrables finaux

- `Rapport_Final_UrgenceNet.pdf` : rapport final de 10 pages, conforme à la limite du sujet.
- `Rapport_Final_UrgenceNet.docx` : version modifiable du rapport.
- `Presentation_UrgenceNet_Soutenance.pptx` : support de soutenance de 10 diapositives.
- `Guide_Soutenance_UrgenceNet.docx` : trame orale minutée et questions/réponses de préparation.
- `evidence/` : captures MinIO utilisées dans le rapport.

Les captures Spark UI, micro-batches, `DESCRIBE HISTORY`, reprise Kafka et sorties détaillées GraphFrames/GraphX restent à joindre si elles sont exigées comme preuves visuelles par le sujet.
