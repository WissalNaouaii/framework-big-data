<div class="cover" markdown="1">
<div class="uni">Université Centrale</div>
<div>Licence Génie Logiciel et Systèmes d'Information — 3<sup>e</sup> année — Semestre 1</div>

<div class="title">Livrable 2 — Partie A<br>Analyse en lot avec MapReduce</div>

<div class="subtitle">NYC Yellow Taxi Trip Records · Hadoop Streaming · Python</div>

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

Le Livrable 1 a permis de mettre en place un cluster Hadoop 3.2.1 sous Docker (1 NameNode, 2 DataNodes, YARN). Ce deuxième livrable l'exploite pour réaliser une **analyse descriptive en lot** (*batch*) d'un jeu de données réel et volumineux : l'ensemble des courses de taxis jaunes de New York du mois de janvier 2024, soit près de **3 millions de lignes**.

Le traitement repose sur le modèle de programmation **MapReduce** :

- la fonction **Map** lit les enregistrements un par un et émet des paires *(clé, valeur)* ;
- la phase de **Shuffle & Sort**, gérée par Hadoop, regroupe et trie toutes les valeurs d'une même clé ;
- la fonction **Reduce** agrège les valeurs de chaque clé pour produire le résultat.

Les procédures map et reduce sont écrites en **Python** et exécutées sur le cluster grâce à **Hadoop Streaming**, qui permet d'utiliser n'importe quel programme lisant l'entrée standard et écrivant sur la sortie standard comme *mapper* ou *reducer*.

Le document présente successivement le jeu de données, les objectifs d'analyse, l'environnement d'exécution, puis les trois jobs MapReduce réalisés, avec pour chacun le code commenté, les résultats et leur interprétation.

# 2. Description du jeu de données

<!-- include: dataset-description.md raw -->

## Chargement dans HDFS

Le fichier CSV est copié dans le conteneur `namenode`, puis déposé dans HDFS (script `batch/load_to_hdfs.ps1`) :

```powershell
PS> docker cp data/taxi_sample.csv namenode:/tmp/taxi_sample.csv
PS> docker exec namenode hdfs dfs -mkdir -p /data/taxi
PS> docker exec namenode hdfs dfs -put -f /tmp/taxi_sample.csv /tmp/taxi_zone_lookup.csv /data/taxi/
PS> docker exec namenode hdfs dfs -ls -h /data/taxi
-rw-r--r--   2 root supergroup    288.3 M 2026-12-07 00:34 /data/taxi/taxi_sample.csv
-rw-r--r--   2 root supergroup     12.0 K 2026-12-07 00:34 /data/taxi/taxi_zone_lookup.csv
```

La commande `hdfs fsck` montre le découpage du fichier en **3 blocs**, chacun répliqué sur les **deux DataNodes** (`172.18.0.3` = datanode2, `172.18.0.4` = datanode1) :

```
/data/taxi/taxi_sample.csv 302273292 bytes, replicated: replication=2, 3 block(s):  OK
0. BP-88056740-...:blk_1073741831_1007 len=134217728 Live_repl=2
   [DatanodeInfoWithStorage[172.18.0.3:9866,...,DISK], DatanodeInfoWithStorage[172.18.0.4:9866,...,DISK]]
1. BP-88056740-...:blk_1073741832_1008 len=134217728 Live_repl=2
   [DatanodeInfoWithStorage[172.18.0.3:9866,...,DISK], DatanodeInfoWithStorage[172.18.0.4:9866,...,DISK]]
2. BP-88056740-...:blk_1073741833_1009 len=33837836 Live_repl=2
   [DatanodeInfoWithStorage[172.18.0.3:9866,...,DISK], DatanodeInfoWithStorage[172.18.0.4:9866,...,DISK]]

Status: HEALTHY
 Total blocks (validated):      3 (avg. block size 100757764 B)
 Average block replication:     2.0
```

<figure markdown="1">
![Navigateur HDFS](screenshots/hdfs-browser-taxi.png)
<figcaption>Figure 1 — Le jeu de données dans le navigateur de fichiers HDFS (réplication 2, blocs de 128 Mo)</figcaption>
</figure>

# 3. Objectifs d'analyse

Nous nous plaçons du point de vue d'un **opérateur de flotte de taxis** (ou de la TLC) qui souhaite mieux répartir ses véhicules et comprendre ses revenus. Trois questions métier guident l'analyse :

| # | Question métier | Job MapReduce | Clé | Valeur agrégée |
|---|---|---|---|---|
| Q1 | **Quand** la demande est-elle la plus forte ? À quelles heures faut-il le plus de taxis en circulation ? | `trips_per_hour` | heure de prise en charge (00–23) | nombre de courses |
| Q2 | Le **mode de paiement** est-il lié au prix de la course ? Quelle part des clients paie par carte ? | `avg_fare_by_payment` | `payment_type` | prix moyen + nombre de courses |
| Q3 | **Où** se trouve la valeur ? Quelles zones génèrent le plus de chiffre d'affaires ? | `revenue_by_zone` | `PULocationID` | chiffre d'affaires total |

Ces trois analyses couvrent trois dimensions complémentaires des données — **temporelle**, **commerciale** et **géographique** — et illustrent trois schémas MapReduce classiques : le **comptage**, la **moyenne** (non associative, qui impose une conception particulière) et la **somme avec jointure** sur une table de référence.

# 4. Environnement d'exécution

## 4.1 Hadoop Streaming

Hadoop étant écrit en Java, un job MapReduce s'écrit nativement en Java. **Hadoop Streaming** (`hadoop-streaming-3.2.1.jar`) lève cette contrainte : il lance le *mapper* et le *reducer* comme des processus externes et communique avec eux par des **flux texte** :

1. chaque tâche *map* reçoit les lignes de son *input split* (ici, un bloc HDFS de 128 Mo) sur l'**entrée standard** du script `mapper.py` ;
2. le *mapper* écrit des lignes `clé<TAB>valeur` sur sa **sortie standard** ;
3. Hadoop trie ces lignes par clé (*shuffle & sort*) et les transmet, **triées**, à l'entrée standard du `reducer.py` ;
4. toutes les lignes d'une même clé arrivent donc **consécutivement** au reducer.

## 4.2 Installation de Python sur les nœuds

Les scripts Python s'exécutent **sur les NodeManagers** (là où YARN lance les tâches), et non sur le poste du développeur. Or les images `bde2020` (Debian 9) ne contiennent pas Python. Le script `docker/install-python.sh` installe `python3` (version 3.5.3) dans les conteneurs `namenode`, `nodemanager1` et `nodemanager2` :

```powershell
PS> foreach ($c in 'namenode','nodemanager1','nodemanager2') {
      docker cp docker/install-python.sh "${c}:/tmp/install-python.sh"
      docker exec $c bash /tmp/install-python.sh }
[namenode] installed: Python 3.5.3
[nodemanager1] installed: Python 3.5.3
[nodemanager2] installed: Python 3.5.3
```

Debian 9 n'étant plus maintenu, ses paquets ont été déplacés sur `archive.debian.org` : le script réécrit `/etc/apt/sources.list` avant l'installation. Conséquence sur le code : Python 3.5 ne supporte pas les *f-strings*, les scripts utilisent donc `str.format()` et la concaténation.

## 4.3 Script de lancement

Le script `batch/run_jobs.sh` s'exécute dans le conteneur `namenode` et soumet les trois jobs à YARN. Pour chaque job, il supprime l'ancien répertoire de sortie (MapReduce refuse d'écraser une sortie existante), lance Hadoop Streaming puis fusionne le résultat avec `hdfs dfs -getmerge`. Le cœur de la commande est :

```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar \
  -D mapreduce.job.name="taxi-trips_per_hour" \
  -D mapreduce.job.reduces=1 \
  -files /batch/trips_per_hour/mapper.py,/batch/trips_per_hour/reducer.py \
  -input  /data/taxi/taxi_sample.csv \
  -output /output/trips_per_hour \
  -mapper   "python3 mapper.py" \
  -combiner "python3 reducer.py" \
  -reducer  "python3 reducer.py"
```

| Option | Rôle |
|---|---|
| `-files` | Copie les scripts (et, pour le job 3, la table des zones) dans le répertoire de travail de chaque tâche via le **cache distribué** |
| `-input` / `-output` | Chemins HDFS d'entrée et de sortie |
| `-mapper`, `-reducer` | Commandes exécutées pour chaque tâche map / reduce |
| `-combiner` | Mini-reducer exécuté **côté map**, avant le transfert réseau (voir 5.3) |
| `mapreduce.job.reduces=1` | Un seul reducer → un seul fichier de résultat, trié par clé |

Depuis Windows, l'ensemble est lancé par `batch/run_all.ps1`, qui copie le dossier `batch/` dans le conteneur, exécute `run_jobs.sh` puis rapatrie les résultats dans `batch/results/`.

## 4.4 Exécution sur le cluster

<figure markdown="1">
![YARN pendant l'exécution](screenshots/yarn-job-running.png)
<figcaption>Figure 2 — Interface YARN pendant l'exécution du job taxi-trips_per_hour (état RUNNING, 2 conteneurs : ApplicationMaster + tâche map)</figcaption>
</figure>

<figure markdown="1">
![HistoryServer](screenshots/historyserver-apps.png)
<figcaption>Figure 3 — HistoryServer après exécution : les trois applications MapReduce sont FINISHED / SUCCEEDED</figcaption>
</figure>

Pendant l'exécution, YARN alloue 2 conteneurs : l'**ApplicationMaster** du job (1,5 Go, qui pilote les tâches) et une **tâche map** (1 Go, arrondi de 512 Mo à l'allocation minimale de 1 024 Mo du *Capacity Scheduler*). Avec 1,5 Go par NodeManager, les tâches map s'exécutent donc les unes après les autres : c'est la limite d'un cluster simulé sur un seul poste.

# 5. Job 1 — Nombre de courses par heure

## 5.1 Question posée

*À quelles heures de la journée la demande de taxis est-elle la plus forte ?* La réponse permet de dimensionner la flotte en circulation heure par heure.

## 5.2 Fonction Map

Pour chaque course, le mapper extrait l'**heure** de la colonne `tpep_pickup_datetime` (colonne 1, format `YYYY-MM-DD HH:MM:SS`, caractères 11 et 12) et émet la paire **`(heure, 1)`**. L'heure est codée sur deux chiffres (`"07"` et non `"7"`) pour que le tri alphabétique du *shuffle* corresponde à l'ordre chronologique.

La ligne d'en-tête du CSV (commençant par `VendorID`) est ignorée. Elle n'est présente que dans le premier bloc, mais chaque mapper effectue le test, car un mapper ignore quel bloc il traite.

<!-- include: ../batch/trips_per_hour/mapper.py python -->

## 5.3 Fonction Reduce (et Combiner)

Le reducer reçoit les paires **triées par clé** : toutes les lignes `"07\t1"` sont consécutives. Il additionne les valeurs tant que la clé ne change pas, et écrit le total lorsqu'une nouvelle clé apparaît. Cet algorithme n'utilise qu'une mémoire constante, quel que soit le volume.

**Combiner.** La somme étant associative et commutative, et le format de sortie `(heure, total)` étant identique au format d'entrée `(heure, 1)`, le même script sert de **combiner** : Hadoop l'exécute à la sortie de chaque tâche map, ce qui transforme localement 1 million de lignes `"18\t1"` en une seule ligne `"18\t71000"` avant le transfert réseau.

<!-- include: ../batch/trips_per_hour/reducer.py python -->

## 5.4 Résultats

| Heure | Courses | Heure | Courses | Heure | Courses |
|---|---|---|---|---|---|
| 00h | 79 090 | 08h | 117 209 | 16h | 190 201 |
| 01h | 53 627 | 09h | 128 970 | 17h | 206 257 |
| 02h | 37 517 | 10h | 138 778 | **18h** | **212 788** |
| 03h | 24 811 | 11h | 150 542 | 19h | 184 032 |
| **04h** | **16 742** | 12h | 164 559 | 20h | 159 989 |
| 05h | 18 764 | 13h | 169 903 | 21h | 160 888 |
| 06h | 41 429 | 14h | 182 898 | 22h | 143 259 |
| 07h | 83 719 | 15h | 189 359 | 23h | 109 275 |

Total : **2 964 606 courses** (contrôle : identique au nombre de lignes du fichier).

<figure markdown="1">
![Courses par heure](../viz/output/01_courses_par_heure.png)
<figcaption>Figure 4 — Nombre de courses par heure de prise en charge (pic en rouge foncé)</figcaption>
</figure>

## 5.5 Interprétation

- **Le pic de demande se situe à 18h** (212 788 courses, soit environ 6 900 par jour), suivi de 17h : c'est l'heure de sortie des bureaux à Manhattan.
- **Le creux est à 4h du matin** (16 742 courses) : la demande varie d'un **facteur 12,7** entre l'heure la plus creuse et l'heure de pointe.
- La demande croît **régulièrement de 6h à 18h**, sans pic matinal marqué : contrairement aux transports en commun, le taxi est peu utilisé pour le trajet domicile-travail du matin (7h–9h ne représentent que 11 % des courses), mais beaucoup pour les déplacements de l'après-midi et de la soirée (15h–19h : **33 %** des courses).
- L'activité reste soutenue jusqu'à minuit (vie nocturne : 79 090 courses à 0h, plus qu'à 7h).

**Recommandation :** concentrer la flotte entre 14h et 22h et prévoir les pauses et les changements d'équipe entre 3h et 6h.

## 5.6 Compteurs du job

| Compteur Hadoop | Valeur | Commentaire |
|---|---|---|
| Launched map tasks | 3 | Une tâche par bloc HDFS de 128 Mo |
| Launched reduce tasks | 1 | Fixé par `mapreduce.job.reduces=1` |
| Map input records | 2 964 607 | Lignes du fichier (dont l'en-tête) |
| Map output records | 2 964 606 | Une paire par course (l'en-tête est ignoré) |
| Combine input → output records | 2 964 606 → **72** | 24 heures × 3 tâches map |
| Reduce shuffle bytes | **798 octets** | Volume transféré sur le réseau |
| Reduce output records | 24 | Une ligne par heure |
| Durée totale | 61 s | dont ~28 s de calcul map cumulé |

Le compteur le plus parlant est la réduction de **2,96 millions** d'enregistrements à **72** par le combiner : grâce à lui, moins d'un kilo-octet traverse le réseau lors du *shuffle*.

# 6. Job 2 — Prix moyen par mode de paiement

## 6.1 Question posée

*Les clients qui paient par carte effectuent-ils des courses plus chères que ceux qui paient en espèces ? Quelle est la part de chaque mode de paiement ?*

## 6.2 Fonction Map

Le mapper lit `payment_type` (colonne 9) et `fare_amount` (colonne 10) et émet **`(payment_type, (1, fare_amount))`**, c'est-à-dire un couple *(nombre, somme)*. Les montants négatifs ou nuls (remboursements, annulations) sont écartés : ce ne sont pas de vrais prix.

**Pourquoi émettre un couple (nombre, somme) et pas directement le prix ?** Parce que **la moyenne n'est pas associative** : la moyenne de moyennes partielles est fausse dès que les groupes n'ont pas la même taille. Par exemple, moyenne(moyenne(10, 20), 60) = moyenne(15, 60) = 37,5, alors que moyenne(10, 20, 60) = 30. En revanche, des couples (nombre, somme) peuvent être additionnés dans n'importe quel ordre : on ne divise qu'**à la toute fin**.

<!-- include: ../batch/avg_fare_by_payment/mapper.py python -->

## 6.3 Combiner

Le combiner additionne, côté map, les couples (nombre, somme) d'une même clé. Son format de sortie est identique à son format d'entrée, condition indispensable puisque Hadoop peut l'exécuter zéro, une ou plusieurs fois.

<!-- include: ../batch/avg_fare_by_payment/combiner.py python -->

## 6.4 Fonction Reduce

Le reducer additionne les couples partiels issus des trois tâches map, puis calcule **moyenne = somme / nombre**. Il ajoute un libellé lisible pour chaque code de paiement (dictionnaire de données de la TLC).

<!-- include: ../batch/avg_fare_by_payment/reducer.py python -->

## 6.5 Résultats

| Code | Mode de paiement | Courses | Part | Chiffre d'affaires ($) | Prix moyen ($) |
|---|---|---|---|---|---|
| 1 | Carte bancaire | 2 318 848 | 79,2 % | 43 036 117,81 | **18,56** |
| 2 | Espèces | 430 621 | 14,7 % | 8 022 210,31 | **18,63** |
| 0 | Inconnu (Flex Fare) | 138 046 | 4,7 % | 2 808 755,13 | **20,35** |
| 4 | Litige | 25 039 | 0,9 % | 492 850,65 | 19,68 |
| 3 | Sans frais | 13 712 | 0,5 % | 236 239,50 | 17,23 |
| | **Total** | **2 926 266** | 100 % | **54 596 173,40** | 18,66 |

<figure markdown="1">
![Répartition des paiements](../viz/output/02_repartition_paiement.png)
<figcaption>Figure 5 — Répartition des courses par mode de paiement</figcaption>
</figure>

<figure markdown="1">
![Prix moyen par paiement](../viz/output/03_prix_moyen_paiement.png)
<figcaption>Figure 6 — Prix moyen de la course par mode de paiement</figcaption>
</figure>

## 6.6 Interprétation

- **La carte bancaire domine très largement** : 79,2 % des courses, contre 14,7 % pour les espèces. Le paiement en espèces devient marginal dans les taxis new-yorkais.
- **Le prix moyen est pratiquement identique entre carte (18,56 $) et espèces (18,63 $)** : le mode de paiement n'est **pas lié** au prix de la course. Notre hypothèse initiale (« les longues courses sont payées par carte ») est infirmée. Cette conclusion est utile pour le Livrable 3 : `payment_type` n'est pas une variable pertinente pour prédire le prix.
- Les courses **« Flex Fare »** (code 0) sont en moyenne **plus chères (20,35 $)** : il s'agit de courses réservées par application à prix fixé d'avance, souvent plus longues.
- Les courses **en litige** (19,68 $) sont légèrement plus chères que la moyenne : les contestations concernent plutôt des courses à montant élevé.
- 38 340 courses (1,3 %) ont été écartées pour montant nul ou négatif ; la majorité sont des litiges et des courses sans frais (remboursements).

## 6.7 Compteurs du job

| Compteur | Valeur |
|---|---|
| Map input / output records | 2 964 607 / 2 926 266 (montants ≤ 0 filtrés) |
| Combine input → output records | 2 926 266 → **13** |
| Reduce shuffle bytes | **287 octets** |
| Reduce output records | 5 |
| Durée totale | 62 s |

# 7. Job 3 — Chiffre d'affaires par zone de prise en charge

## 7.1 Question posée

*Quelles zones de New York génèrent le plus de chiffre d'affaires pour les taxis ?* Cette information permet de positionner les véhicules et les stations de taxis là où la valeur se trouve.

## 7.2 Fonction Map

Le mapper lit `PULocationID` (colonne 7) et `fare_amount` (colonne 10), filtre les montants non positifs et émet **`(zone, (1, fare_amount))`**. Transporter le nombre de courses en plus du montant permet d'obtenir, sans coût supplémentaire, le nombre de courses et le prix moyen par zone.

<!-- include: ../batch/revenue_by_zone/mapper.py python -->

## 7.3 Combiner

<!-- include: ../batch/revenue_by_zone/combiner.py python -->

## 7.4 Fonction Reduce et cache distribué

Le reducer additionne nombres et montants par zone. Pour rendre le résultat lisible, il **joint** chaque identifiant de zone avec son nom et son arrondissement (*borough*), à partir de la table de référence `taxi_zone_lookup.csv` (265 lignes).

Cette table est transmise à chaque tâche par le **cache distribué** de Hadoop : l'option `-files hdfs://namenode:9000/data/taxi/taxi_zone_lookup.csv` copie le fichier depuis HDFS dans le répertoire de travail de la tâche, où le script l'ouvre par un simple chemin relatif. C'est la technique standard de **jointure avec une petite table de référence**, qui évite un second job MapReduce.

<!-- include: ../batch/revenue_by_zone/reducer.py python -->

## 7.5 Résultats

Le job produit **260 lignes** (une par zone de départ). Les 10 zones au plus fort chiffre d'affaires sont :

| Rang | Zone | Arrondissement | Courses | Chiffre d'affaires ($) | Prix moyen ($) |
|---|---|---|---|---|---|
| 1 | JFK Airport | Queens | 141 111 | **8 819 198,38** | **62,50** |
| 2 | LaGuardia Airport | Queens | 88 554 | 3 746 335,03 | 42,31 |
| 3 | Midtown Center | Manhattan | 141 721 | 2 208 659,62 | 15,58 |
| 4 | Times Sq/Theatre District | Manhattan | 104 603 | 1 893 458,15 | 18,10 |
| 5 | Upper East Side South | Manhattan | 141 249 | 1 754 920,09 | 12,42 |
| 6 | Upper East Side North | Manhattan | 135 316 | 1 747 963,78 | 12,92 |
| 7 | Penn Station/Madison Sq West | Manhattan | 103 259 | 1 669 678,13 | 16,17 |
| 8 | Midtown East | Manhattan | 105 451 | 1 596 396,33 | 15,14 |
| 9 | Lincoln Square East | Manhattan | 102 960 | 1 412 313,15 | 13,72 |
| 10 | Midtown North | Manhattan | 84 611 | 1 302 895,75 | 15,40 |

Agrégation par arrondissement (réalisée sur les 260 lignes du résultat) :

| Arrondissement | Courses | Chiffre d'affaires ($) | Part du CA |
|---|---|---|---|
| Manhattan | 2 615 874 | 39 384 849,31 | **72,1 %** |
| Queens | 266 516 | 13 861 748,65 | **25,4 %** |
| Brooklyn | 24 910 | 728 639,17 | 1,3 % |
| Bronx | 6 840 | 225 725,60 | 0,4 % |
| Inconnu / hors NYC | 10 216 | 221 036,53 | 0,4 % |
| Newark (EWR) et Staten Island | 350 | 30 033,27 | < 0,1 % |

<figure markdown="1">
![Top 10 zones](../viz/output/04_top10_zones_ca.png)
<figcaption>Figure 7 — Top 10 des zones de prise en charge par chiffre d'affaires</figcaption>
</figure>

## 7.6 Interprétation

- **L'aéroport JFK est de loin la zone la plus rentable** : 8,82 M$, soit **16,2 % du chiffre d'affaires total** à lui seul. Il compte autant de courses que Midtown Center (≈ 141 000), mais avec un prix moyen **4 fois plus élevé** (62,50 $ contre 15,58 $), car les trajets vers Manhattan sont longs (tarif forfaitaire JFK–Manhattan de 70 $).
- **Les deux aéroports (JFK + LaGuardia) représentent 23,1 % du chiffre d'affaires** : la position de l'aéroport explique pourquoi le Queens pèse 25 % du CA avec seulement 9 % des courses.
- **Manhattan concentre 89 % des courses et 72 % du chiffre d'affaires** : de nombreuses courses courtes et bon marché (12 à 18 $ en moyenne).
- La distribution est **très concentrée** : les 10 premières zones (sur 260) représentent **47,9 %** du chiffre d'affaires, et 186 zones comptent moins de 1 000 courses dans le mois. Les taxis jaunes sont un service essentiellement centré sur Manhattan et les aéroports ; les autres arrondissements sont desservis par les *green cabs* et les VTC.

**Recommandation :** les files d'attente des aéroports sont les postes les plus rémunérateurs par course ; Midtown et l'Upper East Side assurent un volume régulier de courses courtes.

## 7.7 Compteurs du job

| Compteur | Valeur |
|---|---|
| Map input / output records | 2 964 607 / 2 926 266 |
| Combine input → output records | 2 926 266 → **747** (≤ 260 zones × 3 tâches) |
| Reduce shuffle bytes | 13 081 octets |
| Reduce output records | 260 |
| Durée totale | 56 s |

# 8. Validation des résultats

Pour s'assurer de l'exactitude des procédures MapReduce, les trois résultats ont été recalculés indépendamment avec la bibliothèque `pandas` sur le même fichier CSV :

| Contrôle | MapReduce | pandas | Résultat |
|---|---|---|---|
| Somme des courses par heure | 2 964 606 | 2 964 606 | identique, pour chacune des 24 heures |
| Prix moyen carte / espèces | 18,56 / 18,63 | 18,56 / 18,63 | identique pour les 5 modes |
| CA de JFK / LaGuardia / Midtown Center | 8 819 198,38 / 3 746 335,03 / 2 208 659,62 | idem | identique |

De plus, chaque script a d'abord été testé **localement**, sans Hadoop, en simulant le pipeline MapReduce par des tubes Unix sur un échantillon de 50 000 lignes :

```bash
head -50000 taxi_sample.csv | python3 mapper.py | sort | python3 combiner.py | sort | python3 reducer.py
```

La commande `sort` y joue le rôle du *shuffle & sort* de Hadoop. Cette technique permet de déboguer les scripts en quelques secondes avant de les soumettre au cluster.

# 9. Conclusion

Nous avons réalisé trois analyses descriptives sur près de 3 millions de courses de taxi stockées dans HDFS, avec des procédures MapReduce écrites en Python et exécutées sur YARN grâce à Hadoop Streaming. Elles répondent aux trois questions métier posées :

1. **Quand ?** — La demande culmine à **18h** et atteint son minimum à **4h** (rapport de 1 à 12,7) ; l'après-midi et la soirée concentrent l'activité.
2. **Comment ?** — **79 %** des courses sont payées par carte, mais le mode de paiement n'a **pas d'effet** sur le prix moyen (≈ 18,6 $).
3. **Où ?** — **JFK** génère 16 % du chiffre d'affaires ; Manhattan concentre 89 % des courses et 72 % des revenus.

Sur le plan technique, ce livrable met en évidence plusieurs principes de MapReduce :

- le **parallélisme par blocs** : 3 blocs HDFS donnent 3 tâches map ;
- le rôle du **shuffle & sort**, qui garantit que le reducer reçoit les clés groupées et triées ;
- l'intérêt du **combiner**, qui réduit le volume transféré sur le réseau de plusieurs millions d'enregistrements à quelques dizaines ;
- la conception d'un calcul de **moyenne** compatible avec la distribution (couples nombre/somme) ;
- la **jointure** avec une table de référence grâce au **cache distribué**.

La principale limite de MapReduce apparaît aussi : chaque job relit l'intégralité du fichier depuis le disque et écrit ses résultats intermédiaires sur disque, d'où environ une minute par analyse simple. Le Livrable 3 utilisera **Spark**, qui conserve les données en mémoire, pour le traitement en temps réel et l'apprentissage automatique.

# Annexe — Script `run_jobs.sh`

<!-- include: ../batch/run_jobs.sh bash -->
