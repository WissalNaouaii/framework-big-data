<div class="cover" markdown="1">
<div class="uni">Université Centrale</div>
<div>Licence Génie Logiciel et Systèmes d'Information — 3<sup>e</sup> année — Semestre 1</div>

<div class="title">Livrable 3 — Partie B<br>Temps réel, analyse prédictive et version finale</div>

<div class="subtitle">Spark Structured Streaming · Spark MLlib · Visualisation</div>

<div class="meta">
<b>Module :</b> Framework Big Data<br>
<b>Réalisé par :</b> Wissal Naouai<br>
<b>Année universitaire :</b> 2026 / 2027<br>
<b>Dépôt du code :</b> github.com/WissalNaouaii/framework-big-data
</div>
</div>

<div class="toc" markdown="1">
[TOC]
</div>

# 1. Introduction

Le Livrable 1 a mis en place un cluster Hadoop (HDFS + YARN) sous Docker. Le Livrable 2 y a chargé les **2 964 606 courses de taxi jaune de New York de janvier 2024** et les a analysées en lot avec trois jobs MapReduce : demande par heure, prix moyen par mode de paiement et chiffre d'affaires par zone.

Ce dernier livrable complète le projet avec **Apache Spark** et couvre trois objectifs du sujet :

1. **le traitement en temps réel** d'un flux d'événements de courses avec PySpark Structured Streaming ;
2. **l'analyse prédictive** : prédire le prix d'une course avec Spark MLlib ;
3. **la visualisation graphique** de l'ensemble des résultats (batch, streaming, ML).

Il rassemble enfin le **code Python complet** du projet (annexes).

**Pourquoi Spark après MapReduce ?** MapReduce écrit ses résultats intermédiaires sur disque et chaque job relit l'intégralité des données depuis HDFS (environ 60 s par analyse au Livrable 2). Spark construit un plan d'exécution global (DAG) et conserve les données en **mémoire** entre les étapes. C'est indispensable pour le **streaming**, qui traite un micro-lot toutes les 10 secondes, et pour le **machine learning**, dont les algorithmes parcourent les données de nombreuses fois.

# 2. Extension du cluster avec Spark

## 2.1 Choix d'architecture

<figure markdown="1">
![Architecture complète](architecture-complete.png)
<figcaption>Figure 1 — Ajout d'un cluster Spark standalone au cluster Hadoop existant (même réseau, même HDFS)</figcaption>
</figure>

Deux options étaient envisageables : exécuter Spark **sur YARN** (les tâches Spark tournent dans les NodeManagers) ou déployer un cluster **Spark standalone** séparé. Nous avons retenu la seconde pour une raison technique : PySpark 3.2 exige **Python ≥ 3.6** sur chaque nœud qui exécute du code Python, alors que les images Hadoop (Debian 9) ne proposent que **Python 3.5**. Les images `bde2020/spark-*:3.2.1-hadoop3.2` embarquent Python 3.7 et les bibliothèques clientes Hadoop 3.2, compatibles avec notre HDFS 3.2.1.

Spark rejoint le réseau `hadoop-net` et lit ou écrit directement dans HDFS (`hdfs://namenode:9000/...`) : **le stockage reste assuré par Hadoop, le calcul par Spark**.

## 2.2 Déploiement

Le fichier principal `docker/docker-compose.yml` n'est pas modifié. Spark est décrit dans un second fichier, `docker/docker-compose.spark.yml` (annexe E), qui ajoute deux services :

| Service | Image | Rôle | Ports |
|---|---|---|---|
| `spark-master` | `bde2020/spark-master:3.2.1-hadoop3.2` + numpy | Maître Spark ; héberge aussi le *driver* de nos applications | 8080 (UI), 7077 (RPC), 4040 (UI de l'application) |
| `spark-worker` | `bde2020/spark-worker:3.2.1-hadoop3.2` + numpy | Exécuteurs Spark (2 cœurs, 1,5 Go) | 8081 (UI) |

La bibliothèque **numpy**, requise par `pyspark.ml`, est absente des images d'origine. Un Dockerfile de deux lignes l'ajoute (`apk add py3-numpy`). Les dossiers `streaming/` et `ml/` du dépôt sont **montés** dans les conteneurs, si bien que les résultats écrits par les jobs apparaissent directement sous Windows.

```powershell
PS> docker compose -f docker/docker-compose.yml -f docker/docker-compose.spark.yml up -d --build
```

<figure markdown="1">
![Spark master](screenshots/spark-master.png)
<figcaption>Figure 2 — Interface du Spark master : 1 worker vivant (2 cœurs, 1,5 Go)</figcaption>
</figure>

Test de bon fonctionnement : lecture du CSV dans HDFS depuis PySpark.

```
ROWS 2964606 PARTITIONS 3          (≈ 23 s, démarrage de l'application compris)
```

Spark crée **3 partitions**, une par bloc HDFS, exactement comme les 3 tâches map de MapReduce : le parallélisme suit toujours le découpage en blocs.

# 3. Source de streaming

## 3.1 Choix d'un flux simulé

Le sujet propose une source de streaming « API Twitter/X ou flux simulé ». L'API Twitter/X n'est plus accessible gratuitement, et la TLC de New York ne publie pas ses courses en temps réel. Nous avons donc développé un **simulateur réaliste** de courses de taxi, `streaming/producer.py` (annexe A).

Pour que le flux soit représentatif, le simulateur est **calibré sur les résultats réels du Livrable 2** (fichier `batch/results/revenue_by_zone.tsv` produit par le job MapReduce 3) :

| Caractéristique | Règle de simulation | Origine |
|---|---|---|
| Zone de prise en charge | Tirée parmi les **20 zones les plus actives**, avec une probabilité proportionnelle à leur nombre réel de courses | Job 3 (nombre de courses par zone) |
| Prix (`fare`) | Loi normale centrée sur le **prix moyen réel de la zone** (écart-type 35 %), minimum 3 $ | Job 3 (prix moyen par zone) |
| Distance | Déduite du prix (tarif new-yorkais ≈ 3 $ de prise en charge + 4,50 $ par mile), avec ±20 % de bruit | Grille tarifaire TLC |
| Passagers | 1 (75 %), 2 (15 %), 3 à 6 (10 %) | Distribution observée dans le jeu de données |
| Instants d'arrivée | Processus de **Poisson** : intervalles exponentiels, 4 événements/s en moyenne (paramètre `--rate`) | Modèle classique d'arrivées aléatoires indépendantes |

## 3.2 Protocole et format des données

Le producteur est un **serveur TCP** qui écoute sur le port **9999**. Dès qu'un client (la source *socket* de Spark) se connecte, il lui envoie un événement par ligne au format **JSON Lines** :

```json
{"timestamp": "2026-12-07 10:53:25", "pickup_zone": 249, "zone_name": "West Village", "borough": "Manhattan", "fare": 24.46, "trip_distance": 4.21, "passenger_count": 2}
{"timestamp": "2026-12-07 10:53:26", "pickup_zone": 237, "zone_name": "Upper East Side South", "borough": "Manhattan", "fare": 11.79, "trip_distance": 1.79, "passenger_count": 1}
{"timestamp": "2026-12-07 10:53:26", "pickup_zone": 234, "zone_name": "Union Sq", "borough": "Manhattan", "fare": 15.48, "trip_distance": 2.92, "passenger_count": 1}
```

| Champ | Type | Description | Colonne équivalente du dataset |
|---|---|---|---|
| `timestamp` | chaîne `YYYY-MM-DD HH:MM:SS` | Heure de prise en charge (**heure d'événement**) | `tpep_pickup_datetime` |
| `pickup_zone` | entier | Identifiant de zone TLC | `PULocationID` |
| `zone_name`, `borough` | chaîne | Nom de la zone et arrondissement | `taxi_zone_lookup.csv` |
| `fare` | réel ($) | Prix de la course | `fare_amount` |
| `trip_distance` | réel (miles) | Distance | `trip_distance` |
| `passenger_count` | entier | Nombre de passagers | `passenger_count` |

Le producteur s'exécute sur le poste Windows (bibliothèque standard Python uniquement). Le *driver* Spark, dans le conteneur `spark-master`, s'y connecte via le nom spécial `host.docker.internal`, que Docker Desktop résout vers la machine hôte :

```powershell
PS> .\.venv\Scripts\python.exe streaming\producer.py
[producer] calibrated on revenue_by_zone.tsv - top 20 zones by trip count
[producer] listening on 127.0.0.1:9999 - about 4.0 events/s
[producer] client connected: ('127.0.0.1', 49765)
```

# 4. Traitement en temps réel avec Spark Structured Streaming

## 4.1 Principe

**Structured Streaming** est l'API de streaming actuelle de Spark (l'ancienne API à base de DStreams, `pyspark.streaming`, est dépréciée). Elle traite le flux comme une **table qui grandit indéfiniment** : on écrit la requête avec l'API DataFrame habituelle (`select`, `groupBy`, `agg`...), et Spark l'exécute de façon incrémentale par **micro-lots** (*micro-batches*), ici toutes les **10 secondes**.

## 4.2 Chaîne de traitement

Le script `streaming/consumer.py` (annexe B) enchaîne quatre étapes :

| Étape | Code | Rôle |
|---|---|---|
| 1. Source | `spark.readStream.format("socket")` | Lit le socket ligne par ligne → colonne `value` (texte) |
| 2. Parsing | `from_json(value, EVENT_SCHEMA)` puis `to_timestamp` | Transforme chaque ligne JSON en colonnes typées ; `event_time` = heure de la course |
| 3. Agrégation fenêtrée | `withWatermark("event_time", "10 seconds")` + `groupBy(window("event_time", "30 seconds"), zone)` | Nombre de courses, somme et moyenne des prix, distance moyenne, par **fenêtre de 30 s** et par zone |
| 4. Puits | `writeStream.outputMode("append").foreachBatch(...)` | Calcule les indicateurs globaux et le top 3, puis écrit vers la console, HDFS et des fichiers CSV locaux |

**Fenêtres d'heure d'événement.** `window("event_time", "30 seconds")` range chaque course dans une fenêtre fixe (*tumbling window*) selon **l'heure à laquelle la course a eu lieu**, et non selon l'heure de réception par Spark : un événement retardé par le réseau est donc compté dans la bonne fenêtre.

**Watermark.** `withWatermark("event_time", "10 seconds")` indique à Spark d'attendre au plus 10 secondes les événements en retard. Au-delà, la fenêtre est **définitive** : en mode `append`, elle est émise **une seule fois**, et son état est libéré de la mémoire. Sans watermark, Spark devrait conserver indéfiniment l'état de toutes les fenêtres passées.

**Une seule requête.** La source *socket* ouvre une connexion par requête : deux requêtes recevraient deux flux différents. Nous agrégeons donc une seule fois par *(fenêtre, zone)*, puis, dans `foreachBatch`, nous dérivons de ce résultat les indicateurs **globaux** (somme sur les zones) et le **top 3** (fonction de fenêtrage `row_number()` sur chaque fenêtre de temps).

## 4.3 Indicateurs calculés

Pour chaque fenêtre de 30 secondes :

1. **Nombre de courses par minute** = courses de la fenêtre × 60 / 30 ;
2. **Prix moyen global** = Σ prix / Σ courses (somme des sommes par zone, et non moyenne des moyennes) ;
3. **Prix moyen et nombre de courses par zone de prise en charge** ;
4. **Top 3 des zones les plus actives** de la fenêtre.

Les résultats sont écrits :

- sur la **console** du *driver*, à chaque fenêtre ;
- dans **HDFS** : `/streaming/output/trips_per_window`, `/fare_by_zone`, `/top3_zones` (CSV, ajout à chaque micro-lot) ;
- dans `streaming/results/*.csv` sur le poste, pour les graphiques.

L'état de la requête (progression et contenu des fenêtres ouvertes) est sauvegardé dans un **checkpoint** HDFS, `/streaming/checkpoints/run-<horodatage>`.

## 4.4 Exécution

```powershell
PS> docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 `
      /opt/project/streaming/consumer.py --host host.docker.internal --port 9999 --duration 390
```

Extrait de la sortie console (fichier complet : `streaming/results/console_output.txt`) :

```
Streaming query started - reading host.docker.internal:9999, window = 30 seconds

=== Window 01:50:30 -> 01:51:00 ===
  trips: 120   trips/minute: 240   average fare: $22.02
  top 3 zones:
    1. JFK Airport                       13 trips   avg $71.16
    2. Upper East Side South             12 trips   avg $13.26
    3. East Chelsea                       8 trips   avg $18.70

=== Window 01:51:00 -> 01:51:30 ===
  trips: 115   trips/minute: 230   average fare: $20.54
  top 3 zones:
    1. JFK Airport                       14 trips   avg $60.28
    2. Lenox Hill East                   10 trips   avg $14.88
    3. Union Sq                          10 trips   avg $11.95

=== Window 01:52:00 -> 01:52:30 ===
  trips: 135   trips/minute: 270   average fare: $18.99
  top 3 zones:
    1. Lincoln Square East               12 trips   avg $16.74
    2. Midtown Center                    12 trips   avg $15.67
    3. Midtown East                      10 trips   avg $14.95
```

<figure markdown="1">
![Structured Streaming](screenshots/spark-streaming-stats.png)
<figcaption>Figure 3 — Onglet « Structured Streaming » de l'UI Spark (:4040) : débit d'entrée ≈ 4 événements/s, un micro-lot toutes les 10 s</figcaption>
</figure>

## 4.5 Résultats

Le flux a été traité pendant **6 minutes** : **12 fenêtres** de 30 s et **1 389 événements**.

| Indicateur | Valeur |
|---|---|
| Courses par fenêtre (fenêtres complètes) | 104 à 135, moyenne **121,1** (attendu : 4 × 30 = 120) |
| Courses par minute | 208 à 270, moyenne ≈ **242** |
| Prix moyen par fenêtre | 17,96 $ à 22,02 $ |
| Zone n° 1 la plus fréquente | **JFK Airport** (1<sup>re</sup> dans 5 fenêtres sur 12), puis Midtown East (4) |
| Prix moyen à JFK sur le flux | **61,14 $** (Livrable 2 : 62,50 $) |

La première fenêtre (57 courses) est **incomplète** : la requête a démarré au milieu de la fenêtre 01:47:30–01:48:00.

<figure markdown="1">
![Débit streaming](../viz/output/07_streaming_debit.png)
<figcaption>Figure 4 — Débit de courses (rouge) et prix moyen (gris) pour chaque fenêtre de 30 s</figcaption>
</figure>

**Interprétation.** Le débit mesuré (121 courses par fenêtre) correspond à la fréquence configurée du producteur, ce qui valide la chaîne de bout en bout : aucun événement n'est perdu. Les fluctuations du prix moyen (18 à 22 $) s'expliquent presque entièrement par la **présence plus ou moins forte de courses JFK** dans la fenêtre : la fenêtre la plus chère (22,02 $) est celle où JFK compte 13 courses à 71 $ de moyenne. Le flux reproduit ainsi la conclusion du Livrable 2 : **les aéroports tirent le prix moyen vers le haut**. Un tel tableau de bord permettrait à un dispatcher de repérer en quasi temps réel les zones où envoyer des véhicules.

# 5. Analyse prédictive avec Spark MLlib

## 5.1 Problème

**Objectif :** prédire le prix d'une course (`fare_amount`) **au moment de la prise en charge**, par exemple pour afficher une estimation au client.

Il s'agit d'un problème de **régression supervisée** : la cible est numérique et connue pour les 3 millions de courses historiques.

## 5.2 Préparation des données et feature engineering

Le script `ml/train_model.py` (annexe C) lit le CSV directement dans **HDFS**, avec un schéma explicite, ce qui évite le coût d'une inférence de schéma sur 288 Mo.

| Variable (feature) | Construction | Justification |
|---|---|---|
| `pickup_hour` | `hour(tpep_pickup_datetime)` | Trafic, suppléments de nuit et de pointe |
| `pickup_dayofweek` | `dayofweek(...)` (1 = dimanche) | Trafic différent en semaine et le week-end |
| `trip_distance` | brute | Le taximètre facture la distance |
| `passenger_count` | brute | Groupes, trajets vers les aéroports |
| `PULocationID` | brute | Zone de départ (aéroports, forfaits) |

`payment_type` a été **volontairement exclu** : le Livrable 2 a montré que le prix moyen est le même quel que soit le mode de paiement (18,56 $ contre 18,63 $).

**Nettoyage** (cf. qualité des données au Livrable 2) :

- prix compris entre **2,50 $** (prise en charge minimale) et **200 $** ;
- distance strictement positive et inférieure à **100 miles** ;
- suppression des lignes sans `passenger_count` (courses « Flex Fare »).

**Échantillonnage :** 30 % des lignes nettoyées, soit **826 714 courses**, pour tenir dans la mémoire du cluster (1 Go par exécuteur). Ce volume reste très largement suffisant pour 5 variables.

**Découpage :** **80 % entraînement (661 380 lignes) / 20 % test (165 334 lignes)**, aléatoire avec une graine fixe (`seed=42`), ce qui rend les résultats reproductibles. Le jeu de test n'est **jamais** vu pendant l'entraînement.

Les modèles MLlib attendent toutes les variables dans **une seule colonne vecteur** : un `VectorAssembler` les regroupe, au sein d'un `Pipeline` (assemblage puis modèle) qui garantit que les mêmes transformations s'appliquent à l'entraînement et à la prédiction.

## 5.3 Modèles comparés

| Modèle | Principe | Paramètres |
|---|---|---|
| **Régression linéaire** (référence) | prix = a₀ + a₁·heure + a₂·jour + a₃·distance + a₄·passagers + a₅·zone | `maxIter=50` |
| **Random Forest** | Moyenne de 30 arbres de décision, chacun entraîné sur un échantillon *bootstrap* et un sous-ensemble aléatoire de variables ; capte les relations **non linéaires** et les effets de seuil | `numTrees=30`, `maxDepth=10`, `maxBins=64` |

## 5.4 Métriques d'évaluation

- **RMSE** (*Root Mean Squared Error*) : erreur quadratique moyenne, en dollars ; pénalise fortement les grosses erreurs.
- **MAE** (*Mean Absolute Error*) : erreur absolue moyenne en dollars ; erreur « typique ».
- **R²** : part de la variance du prix expliquée par le modèle (1 = parfait, 0 = pas mieux que la moyenne).

## 5.5 Résultats

| Modèle | RMSE ($) | MAE ($) | R² | Temps d'entraînement |
|---|---|---|---|---|
| Régression linéaire | 5,264 | 2,656 | 0,9015 | 6,7 s |
| **Random Forest** | **5,157** | **2,391** | **0,9055** | 42,5 s |

<figure markdown="1">
![Comparaison des modèles](../viz/output/06_comparaison_modeles.png)
<figcaption>Figure 5 — Comparaison des deux modèles sur le jeu de test</figcaption>
</figure>

Le **Random Forest** obtient les meilleures performances sur les trois métriques. Il est sauvegardé dans `ml/model/` et dans HDFS (`/models/fare_model`), et 3 000 prédictions du jeu de test sont exportées dans `ml/predictions.csv`.

Exemples de prédictions (jeu de test) :

| Heure | Jour | Distance (mi) | Pass. | Zone | Prix réel ($) | Prix prédit ($) | Écart ($) |
|---|---|---|---|---|---|---|---|
| 20h | mer. | 0,48 | 1 | 230 (Times Sq) | 6,50 | 8,18 | +1,68 |
| 22h | mar. | 1,04 | 2 | 141 (Lenox Hill W.) | 7,90 | 8,92 | +1,02 |
| 12h | sam. | 2,25 | 2 | 137 (Kips Bay) | 16,30 | 16,08 | −0,22 |
| 11h | mer. | 1,90 | 1 | 238 (UWS North) | 15,60 | 13,98 | −1,62 |
| 7h | lun. | 13,50 | 1 | 71 (Brooklyn) | 46,50 | 51,64 | +5,14 |
| 17h | dim. | 17,09 | 1 | 132 (JFK) | 70,00 | 70,45 | +0,45 |

Sur l'échantillon de 3 000 prédictions, l'**erreur médiane est de 1,52 $** ; **62 %** des prédictions sont à moins de 2 $ du prix réel et **92 %** à moins de 5 $.

<figure markdown="1">
![Réel vs prédit](../viz/output/05_reel_vs_predit.png)
<figcaption>Figure 6 — Prix réel en fonction du prix prédit (Random Forest) ; la diagonale correspond à une prédiction parfaite</figcaption>
</figure>

## 5.6 Interprétation

**Importance des variables** (Random Forest) et coefficients (régression linéaire) :

| Variable | Importance RF | Coefficient linéaire |
|---|---|---|
| `trip_distance` | **79,0 %** | **+3,64 $ par mile** |
| `PULocationID` | **20,1 %** | −0,0004 (sans signification) |
| `pickup_hour` | 0,5 % | −0,006 |
| `passenger_count` | 0,3 % | +0,14 |
| `pickup_dayofweek` | 0,2 % | +0,09 |
| *(constante)* | — | 6,05 $ |

- **La distance explique l'essentiel du prix.** Le coefficient de la régression (+3,64 $ par mile, plus une constante de 6,05 $) retrouve presque exactement la **grille tarifaire officielle** (3 $ de prise en charge + 3,50 $ par mile + une composante liée au temps). C'est pourquoi un simple modèle linéaire atteint déjà R² = 0,90 : le prix d'un taxi est, par construction, presque linéaire en fonction de la distance.
- **La zone de départ est la deuxième variable (20 %) pour le Random Forest, mais inutile pour la régression linéaire.** Un identifiant de zone n'est pas une grandeur : la zone 132 n'est pas « plus grande » que la zone 100. Le modèle linéaire ne peut que multiplier ce numéro par un coefficient, ce qui n'a pas de sens, tandis que les arbres découpent par seuils et isolent des zones précises. Ils apprennent ainsi le **forfait JFK–Manhattan de 70 $** : les courses à exactement 70 $ au départ de JFK sont prédites à 71,34 $ en moyenne (bande verticale à x = 70 sur la figure 6).
- **Le gain du Random Forest est surtout visible sur la MAE (−10 %)**, c'est-à-dire sur l'erreur typique. Le gain sur la RMSE est plus faible (−2 %) car celle-ci est dominée par quelques grosses erreurs que ni l'un ni l'autre des modèles ne peut éviter.
- **Limites.** Les plus grosses erreurs proviennent de courses dont le prix dépend de la **destination** : un trajet Manhattan → JFK est aussi facturé 70 $, mais la destination (`DOLocationID`) n'est pas dans nos variables. La **durée réelle** (embouteillages) est également inconnue au départ. Pistes d'amélioration : ajouter la zone d'arrivée, la durée estimée par un service d'itinéraire, un encodage *one-hot* des zones pour le modèle linéaire, et optimiser les hyperparamètres par validation croisée (`CrossValidator`).

# 6. Visualisations

Toutes les figures sont produites par `viz/generate_charts.py` (annexe D) avec matplotlib et seaborn, en PNG à 150 dpi, à partir des fichiers de résultats des trois parties : `batch/results/*.tsv`, `streaming/results/*.csv`, `ml/predictions.csv` et `ml/metrics.json`.

## 6.1 Analyse en lot (MapReduce)

<figure markdown="1">
![Courses par heure](../viz/output/01_courses_par_heure.png)
<figcaption>Figure 7 — Nombre de courses par heure de prise en charge (janvier 2024)</figcaption>
</figure>

La demande culmine à **18h** (212 788 courses) et atteint son minimum à **4h** (16 742), soit un rapport de **1 à 12,7**. Elle croît régulièrement de 6h à 18h ; le taxi sert davantage aux déplacements de l'après-midi et du soir qu'au trajet domicile-travail du matin.

<figure markdown="1">
![Répartition des paiements](../viz/output/02_repartition_paiement.png)
<figcaption>Figure 8 — Répartition des courses par mode de paiement</figcaption>
</figure>

La **carte bancaire** représente **79,2 %** des courses, les espèces seulement 14,7 %.

<figure markdown="1">
![Prix moyen par paiement](../viz/output/03_prix_moyen_paiement.png)
<figcaption>Figure 9 — Prix moyen par mode de paiement</figcaption>
</figure>

Le prix moyen est **quasiment identique** pour la carte (18,56 $) et les espèces (18,63 $) : le mode de paiement n'influence pas le prix, ce qui justifie son exclusion du modèle prédictif.

<figure markdown="1">
![Top 10 zones](../viz/output/04_top10_zones_ca.png)
<figcaption>Figure 10 — Top 10 des zones par chiffre d'affaires</figcaption>
</figure>

**JFK** génère à lui seul **16,2 %** du chiffre d'affaires (8,82 M$), avec un prix moyen 4 fois supérieur à celui des zones de Manhattan.

## 6.2 Temps réel (Spark Streaming)

<figure markdown="1">
![Top zones streaming](../viz/output/08_streaming_top_zones.png)
<figcaption>Figure 11 — Zones ayant reçu le plus d'événements sur toute la durée du flux</figcaption>
</figure>

Sur l'ensemble du flux, les zones les plus actives sont Upper East Side South (116 événements, 8,4 %) et JFK Airport (115, 8,3 %), conformément à leurs poids réels utilisés par le simulateur. La figure 4 (section 4.5) montre le débit et le prix moyen par fenêtre.

## 6.3 Analyse prédictive

Les figures 5 et 6 (section 5) comparent les deux modèles et illustrent la qualité des prédictions du Random Forest : les points se concentrent le long de la diagonale, avec une dispersion qui augmente pour les courses longues et une bande caractéristique au forfait de 70 $.

# 7. Difficultés rencontrées et solutions

| # | Difficulté | Solution apportée |
|---|---|---|
| 1 | **API Twitter/X devenue payante** : impossible d'obtenir un vrai flux gratuit | Flux **simulé** mais **calibré sur les résultats réels** du Livrable 2 (zones, fréquences, prix moyens), avec des arrivées suivant un processus de Poisson |
| 2 | **Données publiées en Parquet** depuis 2022, alors que Hadoop Streaming lit du texte | Conversion unique en CSV avec pandas/pyarrow (`batch/prepare_dataset.py`) : 47,6 Mo → 288,3 Mo |
| 3 | **Pas de Python dans les images Hadoop** (Debian 9, en fin de vie) : les mappers ne pouvaient pas s'exécuter sur les NodeManagers | Script `docker/install-python.sh` : dépôts redirigés vers `archive.debian.org`, puis installation de Python 3.5 ; code compatible 3.5 (pas de *f-strings*) |
| 4 | **PySpark 3.2 exige Python ≥ 3.6**, incompatible avec les NodeManagers : Spark sur YARN impossible sans reconstruire les images Hadoop | Cluster **Spark standalone** (Python 3.7) sur le même réseau, qui lit HDFS ; numpy ajouté par un Dockerfile de 2 lignes |
| 5 | **Facteur de réplication 3 sur les fichiers écrits par Spark** : `hdfs dfs -ls` montrait `3` et les blocs étaient signalés sous-répliqués (2 DataNodes seulement). Cause : les conteneurs Spark ne lisent pas `hadoop.env`, leur client HDFS prend la valeur par défaut | Option `spark.hadoop.dfs.replication=2` dans les deux applications Spark ; fichiers existants corrigés avec `hdfs dfs -setrep -R 2 /streaming` |
| 6 | **Mémoire limitée** (6 Go pour 9 conteneurs) : les conteneurs YARN de 512 Mo sont arrondis à 1 Go, d'où des tâches map exécutées une par une ; risque de saturation pour Spark | Un seul reducer, *combiners* pour réduire le *shuffle* ; ML entraîné sur un échantillon de 30 % (826 714 lignes) avec 1 Go par exécuteur ; `spark.sql.shuffle.partitions` réduit à 4–8 |
| 7 | **Ligne d'en-tête du CSV** présente dans le premier bloc seulement | Chaque mapper ignore les lignes commençant par `VendorID` |
| 8 | **Données aberrantes** : prix négatifs (−899 $), distances de 312 722 miles | Filtres explicites (prix > 0 pour MapReduce ; 2,50–200 $ et 0–100 miles pour le ML), documentés dans la description du jeu de données |
| 9 | **Source socket et requêtes multiples** : chaque requête Spark ouvre sa propre connexion, donc reçoit un flux différent | Une seule requête agrégée par (fenêtre, zone) ; indicateurs globaux et top 3 dérivés dans `foreachBatch` |
| 10 | **Moyenne non distribuable** : une moyenne de moyennes partielles est fausse | Transport de couples (nombre, somme) dans les jobs MapReduce comme dans le streaming ; division uniquement à la fin |

# 8. Conclusion

Ce troisième livrable achève une chaîne Big Data complète, de l'infrastructure à la valeur métier :

- **Stockage distribué** : HDFS (1 NameNode, 2 DataNodes, réplication 2) conserve le jeu de données, les résultats du streaming et le modèle entraîné.
- **Traitement en lot** : 3 jobs **MapReduce** en Python sur 2,96 millions de courses (Livrable 2).
- **Traitement en temps réel** : **Spark Structured Streaming** agrège un flux d'événements en fenêtres de 30 s (débit, prix moyen, top 3 des zones), avec gestion des retards par watermark.
- **Analyse prédictive** : **Spark MLlib** prédit le prix d'une course avec un **R² de 0,906** et une erreur médiane de 1,52 $ ; le Random Forest surpasse la régression linéaire grâce à sa prise en compte de la zone de départ.
- **Visualisation** : 8 graphiques synthétisent les résultats.

Les deux moteurs sont complémentaires : **MapReduce** reste simple et robuste pour des agrégations ponctuelles sur de gros volumes, tandis que **Spark**, grâce au calcul en mémoire, rend possibles le temps réel et l'apprentissage automatique sur la même infrastructure HDFS.

**Perspectives :** remplacer le socket par **Apache Kafka** (source rejouable et tolérante aux pannes), exécuter Spark sur YARN avec des images Hadoop plus récentes, stocker les données en **Parquet** et enrichir le modèle avec la zone d'arrivée et la durée estimée du trajet.

# Annexe A — `streaming/producer.py`

<!-- include: ../streaming/producer.py python -->

# Annexe B — `streaming/consumer.py`

<!-- include: ../streaming/consumer.py python -->

# Annexe C — `ml/train_model.py`

<!-- include: ../ml/train_model.py python -->

# Annexe D — `viz/generate_charts.py`

<!-- include: ../viz/generate_charts.py python -->

# Annexe E — Configuration Spark

`docker/docker-compose.spark.yml` :

<!-- include: ../docker/docker-compose.spark.yml yaml -->

`docker/spark/Dockerfile` :

<!-- include: ../docker/spark/Dockerfile docker -->

# Annexe F — Code de la partie batch

Le code des procédures MapReduce (mappers, combiners, reducers) est présenté et commenté en détail dans le Livrable 2. Les scripts utilitaires sont reproduits ici pour compléter le code Python du projet.

`batch/prepare_dataset.py` :

<!-- include: ../batch/prepare_dataset.py python -->

`docker/install-python.sh` :

<!-- include: ../docker/install-python.sh bash -->
