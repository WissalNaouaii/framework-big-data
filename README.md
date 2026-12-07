# Framework Big Data — Hadoop + Spark Project

**Université Centrale** — 3ème année GLSI — Semestre 1 — 2026/2027
**Auteur :** Wissal Naouai

## Objectif

Mise en place d'un cluster Hadoop distribué (1 NameNode + 2 DataNodes) avec Docker,
puis analyse de données en lot (MapReduce) et en temps réel (Spark Streaming),
avec un volet machine learning prédictif et visualisation des résultats.

Jeu de données : **NYC Yellow Taxi Trip Records, janvier 2024** (2 964 606 courses, 288 Mo en CSV).

## Structure du dépôt

- `docker/`    — `docker-compose.yml` (Hadoop, 7 conteneurs), `hadoop.env`, `docker-compose.spark.yml` (Spark), `install-python.sh`
- `data/`      — datasets (ignorés par Git ; voir `batch/prepare_dataset.py`)
- `batch/`     — 3 jobs MapReduce en Python (Hadoop Streaming), scripts de lancement, résultats
- `streaming/` — producteur de flux simulé + consumer PySpark Structured Streaming
- `ml/`        — prédiction du prix d'une course avec Spark MLlib (modèle, métriques, prédictions)
- `viz/`       — génération des graphiques (`viz/output/`)
- `docs/`      — livrables (Markdown + PDF), captures d'écran, fiche de préparation à la soutenance

## Livrables

| # | Contenu | Document |
|---|---------|----------|
| 1 | Manuel d'installation du cluster | [docs/livrable-1-manuel-installation.pdf](docs/livrable-1-manuel-installation.pdf) |
| 2 | Partie A — analyse en lot (MapReduce) | [docs/livrable-2-analyse-batch.pdf](docs/livrable-2-analyse-batch.pdf) |
| 3 | Partie B — temps réel, ML, visualisation, code final | [docs/livrable-3-partie-b.pdf](docs/livrable-3-partie-b.pdf) |

## Démarrage rapide (Windows, PowerShell, depuis la racine du dépôt)

```powershell
# 1. Cluster Hadoop + Spark
docker compose -f docker/docker-compose.yml -f docker/docker-compose.spark.yml up -d --build
foreach ($c in 'namenode','nodemanager1','nodemanager2') {
  docker cp docker/install-python.sh "${c}:/tmp/install-python.sh"; docker exec $c bash /tmp/install-python.sh }

# 2. Données (environnement Python local)
python -m venv .venv; .\.venv\Scripts\pip install pandas pyarrow matplotlib seaborn markdown pygments
Invoke-WebRequest https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet -OutFile data/yellow_tripdata_2024-01.parquet
Invoke-WebRequest https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv -OutFile data/taxi_zone_lookup.csv
.\.venv\Scripts\python batch/prepare_dataset.py
.\batch\load_to_hdfs.ps1

# 3. MapReduce
.\batch\run_all.ps1

# 4. Streaming (deux terminaux)
.\.venv\Scripts\python streaming/producer.py
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/streaming/consumer.py --duration 300

# 5. Machine learning
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g /opt/project/ml/train_model.py

# 6. Graphiques et PDF
.\.venv\Scripts\python viz/generate_charts.py
.\.venv\Scripts\python docs/build_pdf.py docs/livrable-3-partie-b.md
```

Interfaces : HDFS http://localhost:9870 · YARN http://localhost:8088 · Historique http://localhost:8188 · Spark http://localhost:8080
