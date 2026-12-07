# Préparation à la soutenance — Framework Big Data

*Fiche de révision personnelle — à relire la semaine précédant la soutenance.*

---

## 1. L'architecture en 2 phrases

> Un cluster **Hadoop 3.2.1** de 7 conteneurs Docker (1 NameNode + 2 DataNodes pour le stockage HDFS, 1 ResourceManager + 2 NodeManagers pour le calcul YARN, 1 HistoryServer) sur un réseau bridge `hadoop-net`, auquel s'ajoute un cluster **Spark 3.2.1** standalone (1 master + 1 worker) qui lit les mêmes données dans HDFS.
> Les ~3 millions de courses de taxi de janvier 2024 (288 Mo, 3 blocs répliqués ×2) sont analysées en lot par **MapReduce** (Hadoop Streaming + Python), puis Spark assure le **temps réel** (Structured Streaming sur un flux simulé) et la **prédiction du prix** (MLlib, Random Forest).

## 2. Rôle de chaque conteneur (1 ligne chacun)

| Conteneur | Rôle |
|---|---|
| `namenode` | Maître HDFS : garde les **métadonnées** (arborescence, fichier → blocs, bloc → DataNodes). UI :9870, RPC :9000 |
| `datanode1`, `datanode2` | Esclaves HDFS : **stockent les blocs**, envoient un heartbeat toutes les 3 s |
| `resourcemanager` | Maître YARN : connaît les ressources du cluster et **décide où lancer les conteneurs**. UI :8088 |
| `nodemanager1`, `nodemanager2` | Esclaves YARN : **exécutent** les conteneurs (tâches map/reduce), 1,5 Go + 1 vCPU chacun |
| `historyserver` | Historique des applications terminées (timeline server). UI :8188 |
| `spark-master` | Maître Spark standalone ; c'est aussi là que tourne le *driver* de nos jobs. UI :8080 (+ :4040 pendant un job) |
| `spark-worker` | Exécuteur Spark (2 cœurs, 1,5 Go). UI :8081 |

## 3. Les 5 concepts à maîtriser

### 3.1 Pourquoi HDFS sépare métadonnées (NameNode) et données (DataNodes)

- Les **métadonnées sont petites** mais consultées à chaque opération → gardées **en mémoire** sur un seul nœud, accès très rapide et cohérence simple (une seule source de vérité).
- Les **données sont volumineuses** → réparties sur de nombreux DataNodes ; ajouter des DataNodes augmente capacité et débit (**scalabilité horizontale**).
- Le client ne demande au NameNode que **où** sont les blocs, puis lit/écrit **directement** sur les DataNodes : le NameNode n'est jamais un goulot d'étranglement pour le flux de données.
- Contrepartie : le NameNode est un **point unique de défaillance** (SPOF) → en production : NameNode *standby* (HA) ou Secondary NameNode pour les checkpoints.

### 3.2 Comment la réplication protège contre la panne d'un DataNode

- Chaque bloc est copié sur `dfs.replication` DataNodes différents (ici **2**).
- Les DataNodes envoient un **heartbeat toutes les 3 s** ; sans nouvelles pendant ~**10 min 30 s**, le NameNode déclare le DataNode mort.
- Il planifie alors la **re-réplication** des blocs devenus sous-répliqués à partir des copies restantes.
- Les lectures continuent immédiatement sur l'autre réplique (démo : `docker stop datanode2` puis `hdfs dfs -cat` fonctionne toujours).
- Avec 2 DataNodes : on tolère **1 panne**, mais la re-réplication est impossible tant que le nœud n'est pas revenu (pas de 3ᵉ nœud).

### 3.3 Pourquoi MapReduce a une phase de shuffle

- Les mappers tournent **en parallèle sur des blocs différents** : les valeurs d'une même clé (ex. heure `18`) sont produites par **les 3 mappers**.
- Pour agréger une clé, il faut **rassembler toutes ses valeurs au même reducer** → c'est le **shuffle** (transfert réseau, partitionnement par hachage de la clé) + **sort** (tri par clé).
- Grâce au tri, le reducer reçoit les clés **groupées et ordonnées** → il peut agréger en mémoire constante (on additionne tant que la clé ne change pas).
- Le shuffle est l'étape la plus coûteuse (disque + réseau) → d'où le **combiner** : job 1, 2,96 millions de paires → **72** après combiner, **798 octets** transférés.

### 3.4 Comment YARN ordonnance les tâches

1. Le client soumet l'application au **ResourceManager**.
2. Le RM demande à un NodeManager de lancer un premier conteneur : l'**ApplicationMaster** (AM) du job.
3. L'AM calcule les *input splits* (3 blocs → 3 tâches map) et **demande des conteneurs** au RM (512 Mo chacun, arrondis à 1 024 Mo, l'allocation minimale).
4. Le **scheduler** du RM (ici *Capacity Scheduler*) accorde des conteneurs selon les ressources libres, en privilégiant la **localité des données** (le nœud qui détient le bloc).
5. Les **NodeManagers** lancent les conteneurs et surveillent leur mémoire ; l'AM suit la progression et relance les tâches en échec.
6. À la fin, l'AM se désenregistre ; l'historique est disponible dans le HistoryServer.

### 3.5 Pourquoi Spark est plus rapide que MapReduce

- MapReduce écrit **sur disque** entre map et reduce, et chaque job relit ses données depuis HDFS. Un enchaînement de N jobs = N lectures/écritures disque.
- Spark construit un **DAG** de transformations (évaluation paresseuse), les **optimise** (Catalyst pour les DataFrames) et garde les résultats intermédiaires **en mémoire** (`cache()`).
- Essentiel pour le **machine learning** (algorithmes itératifs qui relisent les données à chaque itération) et pour le **streaming** (micro-batchs toutes les 10 s, impossible avec le démarrage d'un job MapReduce ≈ 10–20 s).
- Ordre de grandeur sur notre cluster : un job MapReduce simple ≈ **60 s** ; Spark compte les 3 M de lignes en ≈ **20 s** application comprise.

## 4. Questions probables du jury + réponses modèles

**Q1. Pourquoi un facteur de réplication de 2 et pas 3 (la valeur par défaut) ?**
Le facteur ne peut pas dépasser le nombre de DataNodes : avec 2 DataNodes, une 3ᵉ copie n'aurait aucun nœud où se placer (blocs perpétuellement *under-replicated*). 2 copies sur 2 nœuds distincts permettent déjà de tolérer la panne d'un DataNode. En production, avec ≥ 3 nœuds et plusieurs racks, on garderait 3.

**Q2. Que se passe-t-il si un DataNode tombe ?**
Le NameNode ne reçoit plus ses heartbeats ; après ~10 min 30 s il le déclare mort. Les lectures basculent immédiatement sur l'autre réplique (aucune perte de données). Les blocs deviennent sous-répliqués et le NameNode programmerait leur copie vers un autre DataNode — ici impossible faute de 3ᵉ nœud, donc l'état redevient HEALTHY au retour du DataNode. Côté YARN, les tâches en cours sur un nœud défaillant sont relancées ailleurs par l'ApplicationMaster.

**Q3. Expliquez le flux d'écriture HDFS.**
(1) Le client demande au NameNode de créer le fichier ; (2) pour chaque bloc, le NameNode renvoie une liste de DataNodes (ici 2) ; (3) le client envoie les données par paquets au **premier** DataNode, qui les transmet au **second** : c'est le **pipeline de réplication** ; (4) les accusés de réception remontent le pipeline ; (5) bloc plein (128 Mo) → nouveau bloc ; (6) à la fermeture, le NameNode valide le fichier. Notre CSV de 288 Mo = 128 + 128 + 32 Mo = 3 blocs.

**Q4. Pourquoi Spark plutôt que MapReduce pour la partie B ?**
Le temps réel exige des traitements toutes les quelques secondes : Spark Structured Streaming traite des micro-batchs en mémoire, alors qu'un job MapReduce met 10–20 s rien qu'à démarrer. Le ML est itératif (Random Forest, descente de gradient) : Spark garde le jeu d'entraînement en cache au lieu de relire HDFS à chaque itération. Et MLlib fournit les algorithmes prêts à l'emploi.

**Q5. Comment MLlib s'intègre-t-il à l'écosystème Hadoop ?**
Spark lit les données directement dans **HDFS** (`hdfs://namenode:9000/data/taxi/...`), une partition par bloc (3 partitions = 3 blocs, comme les 3 mappers). MLlib travaille sur des DataFrames Spark distribués ; le modèle entraîné est sauvegardé dans HDFS (`/models/fare_model`). Spark peut aussi s'exécuter sur YARN ; nous avons utilisé le mode standalone car les NodeManagers n'ont que Python 3.5 alors que PySpark 3.2 exige ≥ 3.6.

**Q6. À quoi sert le combiner, et pourquoi le job 2 a-t-il un combiner différent du reducer ?**
Le combiner pré-agrège la sortie d'un mapper **avant le shuffle** pour réduire le trafic réseau. Il doit avoir le même format d'entrée et de sortie, car Hadoop peut l'exécuter 0, 1 ou plusieurs fois. Pour une somme (jobs 1 et 3), le reducer convient. Pour une **moyenne** (job 2), non : la moyenne de moyennes est fausse. On transporte donc des couples **(nombre, somme)** que le combiner additionne, et seul le reducer final divise.

**Q7. Comment le mapper sait-il quelle partie du fichier traiter ? Et la ligne d'en-tête ?**
Hadoop découpe l'entrée en *input splits* (= blocs HDFS, 128 Mo) et lance une tâche map par split, de préférence sur un nœud qui détient le bloc (localité). Une ligne coupée entre deux blocs est lue entièrement par le split où elle commence. L'en-tête n'est que dans le 1ᵉʳ bloc, mais chaque mapper le teste (`startswith("VendorID")`) car un mapper ignore quel bloc il lit.

**Q8. Votre flux temps réel est simulé : est-ce encore du « temps réel » ?**
Oui pour le traitement : Spark ne fait aucune différence entre une source simulée et une vraie (socket TCP, événements horodatés à l'émission). L'API Twitter/X étant devenue payante, le sujet autorise un flux simulé. Pour qu'il reste réaliste, le producteur est **calibré sur les résultats réels du job 3** : il ne tire que les 20 zones les plus actives, avec leur fréquence et leur prix moyen réels, et des arrivées suivant un processus de Poisson.

**Q9. Qu'est-ce qu'une fenêtre et un watermark en Structured Streaming ?**
La **fenêtre** (30 s, *tumbling*) regroupe les événements selon leur **heure d'événement** (quand la course a eu lieu) et non leur heure d'arrivée. Le **watermark** (10 s) indique jusqu'à quand attendre les événements en retard : passé ce délai, la fenêtre est considérée comme définitive, émise une seule fois (mode `append`) et son état est libéré de la mémoire.

**Q10. Comment avez-vous évalué le modèle, et pourquoi le Random Forest est-il meilleur ?**
Découpage aléatoire 80 % entraînement / 20 % test (graine fixe), puis RMSE, MAE et R² sur le test, jamais vu à l'entraînement. La régression linéaire suppose une relation linéaire et traite `PULocationID` comme un nombre (la zone 132 n'est pas « plus grande » que la zone 100). Le Random Forest découpe l'espace par seuils : il capte les effets non linéaires (forfait aéroport JFK de 70 $) et traite correctement les identifiants de zone (importance 20 %). **Mais soyez honnête : l'écart est faible** (R² 0,9055 contre 0,9015 ; MAE −10 %, RMSE −2 %), car le prix d'un taxi est par construction presque linéaire en distance (coefficient +3,64 $/mile ≈ tarif officiel). Les grosses erreurs restantes viennent de la **destination** (Manhattan → JFK = aussi 70 $), absente des variables : ce serait la première amélioration.

**Q11. Quelles difficultés avez-vous rencontrées ?**
(1) Pas de Python dans les images Hadoop (Debian 9 obsolète) → installation via `archive.debian.org`, et code compatible Python 3.5 (pas de f-strings). (2) PySpark incompatible avec Python 3.5 → Spark en mode standalone, avec numpy ajouté par un Dockerfile de 2 lignes. (3) Données au format Parquet → conversion en CSV pour Hadoop Streaming. (4) Données sales (montants négatifs, distances aberrantes) → filtres. (5) Mémoire limitée (6 Go pour 9 conteneurs) → tâches map exécutées une par une, échantillon de 30 % pour le ML. (6) API Twitter payante → flux simulé.

**Q12. Que changeriez-vous pour passer en production ?**
Plusieurs machines physiques ; réplication 3 et *rack awareness* ; NameNode en haute disponibilité (ZooKeeper) ; Kafka à la place du socket (source rejouable, tolérante aux pannes) ; Spark sur YARN ; stockage Parquet plutôt que CSV (6× plus compact, lecture par colonnes) ; sécurité Kerberos.

## 5. Chiffres clés à connaître par cœur

| Élément | Valeur |
|---|---|
| Jeu de données | NYC Yellow Taxi, janvier 2024, **2 964 606** courses, 19 colonnes, **288 Mo** CSV |
| Blocs HDFS | **3** (128 + 128 + 32 Mo), réplication **2** |
| Job 1 | Pic à **18h** (212 788 courses), creux à **4h** (16 742) |
| Job 2 | Carte **79,2 %** ; prix moyen carte **18,56 $** ≈ espèces **18,63 $** |
| Job 3 | **JFK** : 8,82 M$ = **16,2 %** du CA ; Manhattan = 72 % du CA |
| Combiner job 1 | 2,96 M → **72** enregistrements, 798 octets transférés |
| Durée d'un job MapReduce | ≈ 60 s |
| Streaming | fenêtres de **30 s**, watermark 10 s, micro-batch toutes les 10 s, ~4 événements/s |
| ML (826 714 courses, 80/20) | Linéaire : RMSE 5,26 $, MAE 2,66 $, R² 0,9015 — **Random Forest : RMSE 5,16 $, MAE 2,39 $, R² 0,9055** |
| Importances RF | distance **79 %**, zone de départ **20 %**, heure/jour/passagers < 1 % |
| Coefficient linéaire | **+3,64 $ par mile** + 6,05 $ de constante (≈ grille tarifaire réelle) |
| Streaming (6 min) | 12 fenêtres, 1 389 événements, ≈ 121 courses / fenêtre (attendu 120), JFK n° 1 dans 5 fenêtres |

## 6. Captures d'écran pour les slides

- [ ] Schéma d'architecture (`docs/hadoop-cluster-architecture.drawio.png`)
- [ ] `docker compose ps` : 7 conteneurs healthy (+ 2 Spark)
- [ ] NameNode :9870 — Overview (2 Live Nodes) et onglet Datanodes
- [ ] YARN :8088 — Nodes (2 NodeManagers, 3 Go, 2 vCores)
- [ ] Navigateur HDFS `/data/taxi` (288 Mo, réplication 2)
- [ ] `hdfs fsck` du CSV : 3 blocs, `Live_repl=2`, HEALTHY
- [ ] YARN pendant un job (RUNNING) et HistoryServer (3 jobs SUCCEEDED)
- [ ] Les 4 graphiques batch (`viz/output/01` à `04`)
- [ ] Spark master :8080 et onglet *Structured Streaming* (:4040)
- [ ] Sortie console du consumer (une fenêtre avec son top 3)
- [ ] Graphiques ML (`05_reel_vs_predit`, `06_comparaison_modeles`) et streaming (`07`, `08`)

## 7. Script de la démonstration (≈ 8 minutes)

**Avant la soutenance (à la maison, la veille) :** démarrer Docker Desktop, lancer le cluster, vérifier que tout est *healthy*, installer Python dans les conteneurs, garder les résultats déjà calculés en secours.

```powershell
cd C:\Users\Wissal\framework-big-data
docker compose -f docker/docker-compose.yml -f docker/docker-compose.spark.yml up -d
# attendre ~60 s
foreach ($c in 'namenode','nodemanager1','nodemanager2') {
  docker cp docker/install-python.sh "${c}:/tmp/install-python.sh"; docker exec $c bash /tmp/install-python.sh }
```

**1. Le cluster (1 min)**
```powershell
docker compose -f docker/docker-compose.yml -f docker/docker-compose.spark.yml ps
```
→ Montrer `localhost:9870` (2 Live Nodes, onglet Datanodes) puis `localhost:8088` (2 nodes).

**2. Les données dans HDFS (1 min)**
```powershell
docker exec namenode hdfs dfs -ls -h /data/taxi
docker exec namenode hdfs fsck /data/taxi/taxi_sample.csv -files -blocks -locations
```
→ Expliquer : 3 blocs, chacun sur les 2 DataNodes. Montrer le navigateur de fichiers (Utilities → Browse).

**3. Un job MapReduce en direct (1,5 min)**
```powershell
.\batch\run_all.ps1 trips_per_hour
```
→ Pendant l'exécution, montrer `localhost:8088` (application RUNNING). À la fin : `map 100% reduce 100%`, compteurs *Combine input/output records*, puis `Get-Content batch\results\trips_per_hour.tsv`. Ouvrir le graphique `viz/output/01_courses_par_heure.png`.

**4. Le code (1,5 min)** — Ouvrir `batch/avg_fare_by_payment/mapper.py` puis `combiner.py` / `reducer.py` : expliquer le couple (nombre, somme).

**5. Le streaming (2 min)**
Terminal 1 (Windows) :
```powershell
.\.venv\Scripts\python.exe streaming\producer.py
```
Terminal 2 :
```powershell
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/streaming/consumer.py --duration 120
```
→ Attendre la première fenêtre (~40 s) : débit, prix moyen, top 3 des zones. Montrer `localhost:4040` → *Structured Streaming*.

**6. Le machine learning (1 min)** — Ne pas réentraîner en direct (~2–3 min) : montrer `ml/metrics.json`, puis les graphiques `05_reel_vs_predit.png` et `06_comparaison_modeles.png`. Si le temps le permet, lancer :
```powershell
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g /opt/project/ml/train_model.py --sample 0.05
```

**Plan B si quelque chose échoue en direct :** tous les résultats sont dans le dépôt (`batch/results/`, `ml/metrics.json`, `streaming/results/`, `viz/output/`) et les captures d'écran dans `docs/screenshots/`.
