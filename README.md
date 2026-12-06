# Framework Big Data — Hadoop + Spark Project

**Université Centrale** — 3ème année GLSI — Semestre 1 — 2026/2027
**Auteur :** Wissal Naouai

## Objectif

Mise en place d'un cluster Hadoop distribué (1 NameNode + 2 DataNodes) avec Docker,
puis analyse de données en lot (MapReduce) et en temps réel (Spark Streaming),
avec un volet machine learning prédictif et visualisation des résultats.

## Structure du dépôt

- `docker/`    — docker-compose, Dockerfiles, configs Hadoop/Spark
- `data/`      — datasets (ignorés par Git)
- `batch/`     — jobs MapReduce
- `streaming/` — scripts PySpark Streaming
- `ml/`        — modèle ML prédictif
- `viz/`       — notebooks et visualisations
- `docs/`      — manuel d'installation + livrables Blackboard

## Livrables

| # | Contenu | Deadline |
|---|---------|----------|
| 1 | Manuel d'installation du cluster | Semaine 5 |
| 2 | Partie A — analyse en lot (MapReduce) | Semaine 9 |
| 3 | Partie B — temps réel + version finale | Semaine 13 |
