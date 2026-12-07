<div class="cover" markdown="1">
<div class="uni">Université Centrale</div>
<div>Licence Génie Logiciel et Systèmes d'Information — 3<sup>e</sup> année — Semestre 1</div>

<div class="title">Livrable 1<br>Manuel d'installation d'un cluster Hadoop avec Docker</div>

<div class="subtitle">1 NameNode · 2 DataNodes · YARN · HistoryServer</div>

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

# 1. Introduction et objectifs

## 1.1 Contexte

Les volumes de données produits par les organisations dépassent aujourd'hui les capacités de stockage et de traitement d'une machine unique. Le framework **Apache Hadoop** répond à ce besoin en répartissant à la fois le **stockage** (système de fichiers distribué HDFS) et le **calcul** (gestionnaire de ressources YARN et modèle de programmation MapReduce) sur plusieurs machines.

Dans un contexte pédagogique, disposer de plusieurs serveurs physiques n'est pas réaliste. Nous avons donc choisi de **simuler un cluster complet sur un seul poste** grâce à **Docker** : chaque démon Hadoop s'exécute dans un conteneur isolé, possède son propre nom d'hôte et communique avec les autres conteneurs à travers un réseau virtuel, exactement comme le feraient des machines distinctes dans un centre de données.

## 1.2 Objectifs du manuel

Ce manuel décrit de manière reproductible l'installation d'un cluster Hadoop 3.2.1 composé de :

- **1 NameNode** (maître HDFS) ;
- **2 DataNodes** (esclaves HDFS) ;
- **1 ResourceManager** et **2 NodeManagers** (couche YARN) ;
- **1 HistoryServer** (historique des applications terminées).

À l'issue de la lecture, le lecteur doit être capable de :

1. préparer un poste Windows 10/11 (WSL2 + Docker Desktop) ;
2. déployer le cluster avec une seule commande `docker compose up -d` ;
3. vérifier que HDFS et YARN fonctionnent (interfaces Web, commandes HDFS, réplication des blocs) ;
4. diagnostiquer les problèmes les plus courants.

Ce cluster sert de socle aux livrables suivants : l'analyse en lot avec MapReduce (Livrable 2) puis le traitement temps réel et l'analyse prédictive avec Spark (Livrable 3).

## 1.3 Conventions

- Les commandes précédées de `PS>` sont exécutées dans **PowerShell** sur l'hôte Windows.
- Les commandes précédées de `#` sont exécutées **dans un conteneur** (par exemple après `docker exec -it namenode bash`).
- Toutes les commandes sont lancées depuis la racine du dépôt `framework-big-data`.

# 2. Prérequis matériels et logiciels

## 2.1 Matériel

| Ressource | Minimum | Configuration utilisée |
|---|---|---|
| Processeur | 4 cœurs, virtualisation activée (VT-x / AMD-V) | 4 cœurs alloués à Docker |
| Mémoire vive | 8 Go (16 Go recommandés) | 16 Go, dont 6 Go alloués à Docker |
| Disque | 20 Go libres | SSD, ~10 Go utilisés (images + volumes) |

La virtualisation matérielle doit être activée dans le BIOS/UEFI ; on peut le vérifier dans le *Gestionnaire des tâches → Performances → Processeur → Virtualisation : Activé*.

## 2.2 Logiciels

| Logiciel | Version testée | Rôle |
|---|---|---|
| Windows | 11 Home (10/11 Pro ou Home acceptés) | Système hôte |
| WSL2 | 3.0.5 (noyau 6.18) | Noyau Linux léger utilisé par Docker Desktop |
| Ubuntu (WSL) | 26.04 LTS | Distribution Linux (optionnelle, utile pour le shell) |
| Docker Desktop | 29.10.1 (Compose v5.8.1) | Moteur de conteneurs + orchestration locale |
| Git | 2.49 | Récupération du dépôt |
| Navigateur Web | Edge / Chrome / Firefox | Accès aux interfaces Hadoop |

## 2.3 Images Docker utilisées

Nous utilisons les images **Big Data Europe (`bde2020`)**, largement employées dans l'enseignement car elles préconfigurent Hadoop et permettent de surcharger les fichiers XML par variables d'environnement :

| Image | Version | Contenu |
|---|---|---|
| `bde2020/hadoop-namenode` | `2.0.0-hadoop3.2.1-java8` | Hadoop 3.2.1, OpenJDK 1.8.0_232 |
| `bde2020/hadoop-datanode` | `2.0.0-hadoop3.2.1-java8` | idem |
| `bde2020/hadoop-resourcemanager` | `2.0.0-hadoop3.2.1-java8` | idem |
| `bde2020/hadoop-nodemanager` | `2.0.0-hadoop3.2.1-java8` | idem |
| `bde2020/hadoop-historyserver` | `2.0.0-hadoop3.2.1-java8` | idem |

Toutes les images partagent la même version de Hadoop, ce qui garantit la compatibilité des protocoles RPC entre les démons.

# 3. Architecture du cluster

## 3.1 Vue d'ensemble

<figure markdown="1">
![Architecture du cluster Hadoop](hadoop-cluster-architecture.drawio.png)
<figcaption>Figure 1 — Architecture logique du cluster : rôles maîtres (à gauche) et rôles esclaves (à droite)</figcaption>
</figure>

La figure 1 présente l'**architecture logique** maître/esclave de Hadoop. Le client interroge d'abord le NameNode pour connaître l'emplacement des blocs (flux bleu), puis lit ou écrit les données **directement** auprès des DataNodes (flux vert). Les DataNodes envoient des *heartbeats* toutes les 3 secondes au NameNode (flux rouge) et se répliquent les blocs entre eux (pipeline de réplication).

Au niveau **physique** (déploiement Docker), nous avons choisi d'isoler **chaque démon dans son propre conteneur**, soit 7 conteneurs au total :

| Rôle logique (figure 1) | Conteneur(s) Docker | Couche |
|---|---|---|
| HDFS NameNode | `namenode` | Stockage — maître |
| HDFS DataNode (×2) | `datanode1`, `datanode2` | Stockage — esclaves |
| YARN ResourceManager | `resourcemanager` | Calcul — maître |
| YARN NodeManager (×2) | `nodemanager1`, `nodemanager2` | Calcul — esclaves |
| History / Timeline Server | `historyserver` | Supervision |

Ce découpage « un processus par conteneur » est la bonne pratique Docker : chaque démon peut être redémarré, observé (`docker logs`) et dimensionné indépendamment.

## 3.2 Rôle de chaque composant

### NameNode (conteneur `namenode`)

Le NameNode est le **maître de HDFS**. Il ne stocke aucune donnée utilisateur ; il conserve en mémoire les **métadonnées** du système de fichiers :

- l'arborescence des fichiers et répertoires (*namespace*) ;
- la correspondance **fichier → liste de blocs** ;
- la correspondance **bloc → DataNodes** qui en possèdent une copie.

Ces métadonnées sont persistées sur disque (fichiers `fsimage` et `edits`) dans le volume Docker `hadoop_namenode`, monté sur `/hadoop/dfs/name`. Le NameNode expose le port RPC **9000** (utilisé par les clients, `fs.defaultFS = hdfs://namenode:9000`) et l'interface Web **9870**.

### DataNodes (conteneurs `datanode1`, `datanode2`)

Les DataNodes **stockent les blocs** de données (128 Mo par défaut) sur leur disque local, ici les volumes `hadoop_datanode1` et `hadoop_datanode2`. Ils :

- envoient un *heartbeat* au NameNode toutes les 3 secondes pour signaler qu'ils sont vivants ;
- envoient périodiquement un *block report* (liste des blocs détenus) ;
- servent directement les lectures/écritures des clients ;
- participent au **pipeline de réplication** : lors d'une écriture, le premier DataNode transmet le bloc au second.

Avec 2 DataNodes, nous avons fixé le **facteur de réplication à 2** : chaque bloc existe en deux exemplaires, un sur chaque DataNode. La perte d'un DataNode n'entraîne donc aucune perte de données.

### ResourceManager (conteneur `resourcemanager`)

Le ResourceManager est le **maître de YARN** (*Yet Another Resource Negotiator*). Il connaît les ressources (mémoire, vCPU) de chaque NodeManager et décide **où** exécuter les conteneurs d'une application. Il utilise ici le **Capacity Scheduler**. Son interface Web est exposée sur le port **8088**.

### NodeManagers (conteneurs `nodemanager1`, `nodemanager2`)

Les NodeManagers sont les **esclaves de YARN**. Chacun annonce ses ressources au ResourceManager (ici **1 536 Mo et 1 vCPU**), lance les conteneurs de tâches (*ApplicationMaster*, tâches *map* et *reduce*) et surveille leur consommation. Le service auxiliaire `mapreduce_shuffle` leur permet de servir les sorties des tâches *map* aux tâches *reduce*.

### HistoryServer (conteneur `historyserver`)

Le HistoryServer (YARN *ApplicationHistory / Timeline Server*) conserve l'historique des applications terminées : durée, nombre de conteneurs, journaux agrégés. Il est accessible sur le port **8188** et ses données sont persistées dans le volume `hadoop_historyserver`.

## 3.3 Topologie réseau

Tous les conteneurs sont connectés au réseau Docker de type **bridge** nommé `hadoop-net`. Ce réseau offre :

- **une résolution DNS interne** : chaque conteneur est joignable par son nom d'hôte (`namenode`, `datanode1`, `resourcemanager`...). C'est pourquoi les fichiers de configuration utilisent `hdfs://namenode:9000` et non une adresse IP ;
- **l'isolation** : les ports internes (9864, 9866, 8042, 8030-8032...) ne sont pas visibles depuis Windows ;
- **la publication sélective de ports** vers l'hôte, uniquement pour les interfaces utiles :

| Port hôte | Conteneur | Service |
|---|---|---|
| 9870 | namenode | Interface Web HDFS |
| 9000 | namenode | RPC HDFS (`fs.defaultFS`) |
| 8088 | resourcemanager | Interface Web YARN |
| 8188 | historyserver | Interface Web de l'historique |

## 3.4 Ordre de démarrage

Les images `bde2020` intègrent un mécanisme d'attente : la variable `SERVICE_PRECONDITION` liste les couples `hôte:port` qui doivent répondre avant que le démon ne démarre. Cela impose l'ordre suivant :

1. `namenode` démarre en premier ;
2. `datanode1` et `datanode2` attendent `namenode:9870` ;
3. `resourcemanager` attend le NameNode et les deux DataNodes (`:9864`) ;
4. `nodemanager1`/`nodemanager2` et `historyserver` attendent `resourcemanager:8088`.

La clé `depends_on` de Docker Compose garantit l'ordre de **création** des conteneurs, tandis que `SERVICE_PRECONDITION` garantit que le service précédent est réellement **prêt**.

# 4. Installation des prérequis

## 4.1 Activation de WSL2

Docker Desktop sous Windows s'appuie sur WSL2 (*Windows Subsystem for Linux*), qui fournit un véritable noyau Linux dans une machine virtuelle légère. Dans un PowerShell **lancé en tant qu'administrateur** :

```powershell
PS> wsl --install                  # active WSL + la plateforme de machine virtuelle, installe Ubuntu
PS> wsl --set-default-version 2    # garantit que les distributions utilisent WSL2
```

Redémarrer ensuite l'ordinateur. Au premier lancement d'Ubuntu, créer un utilisateur Linux. Vérifier l'installation :

```powershell
PS> wsl --version
WSL version: 3.0.5.0
Kernel version: 6.18.58.1-1
PS> wsl -l -v
  NAME              STATE           VERSION
* Ubuntu            Stopped         2
  docker-desktop    Running         2
```

La colonne `VERSION` doit indiquer **2**.

## 4.2 Installation de Docker Desktop

1. Télécharger Docker Desktop depuis le site officiel de Docker (`docker.com/products/docker-desktop`).
2. Lancer l'installeur et **cocher l'option « Use WSL 2 instead of Hyper-V »**.
3. Redémarrer la session Windows si demandé, puis lancer Docker Desktop.
4. Dans *Settings → General*, vérifier que **« Use the WSL 2 based engine »** est coché.
5. Dans *Settings → Resources → WSL Integration*, activer l'intégration avec la distribution Ubuntu (facultatif).

Vérification :

```powershell
PS> docker version --format "{{.Server.Version}}"
29.10.1
PS> docker compose version
Docker Compose version v5.8.1
PS> docker run --rm hello-world
Hello from Docker!
```

## 4.3 Limitation de la mémoire allouée à Docker

Par défaut, WSL2 peut consommer jusqu'à 50 % de la mémoire de l'hôte, ce qui peut ralentir fortement Windows. Nous limitons explicitement les ressources en créant le fichier `C:\Users\<utilisateur>\.wslconfig` :

```ini
[wsl2]
memory=6GB      # mémoire maximale de la VM WSL2 (donc de Docker)
processors=4    # nombre de cœurs virtuels
swap=2GB        # espace d'échange
```

Puis appliquer la configuration :

```powershell
PS> wsl --shutdown     # arrête la VM WSL2 ; Docker Desktop la relance au démarrage
```

**Justification du dimensionnement :** les 7 conteneurs Hadoop consomment environ 3 à 3,5 Go au repos. YARN dispose de 2 × 1 536 Mo pour exécuter les tâches. 6 Go laissent donc une marge suffisante, tout en préservant 10 Go pour Windows.

# 5. Déploiement du cluster

## 5.1 Structure du dépôt

```powershell
PS> git clone https://github.com/WissalNaouaii/framework-big-data.git
PS> cd framework-big-data
```

```
framework-big-data/
├── docker/
│   ├── docker-compose.yml   # définition des 7 services, du réseau et des volumes
│   └── hadoop.env           # configuration Hadoop (core, hdfs, yarn, mapred)
├── data/                    # jeux de données (ignorés par Git)
├── batch/                   # jobs MapReduce (Livrable 2)
├── streaming/               # PySpark Streaming (Livrable 3)
├── ml/                      # apprentissage automatique (Livrable 3)
├── viz/                     # visualisations (Livrable 3)
└── docs/                    # livrables et captures d'écran
```

## 5.2 Le fichier `docker-compose.yml`

Le fichier `docker/docker-compose.yml` (listing complet en **annexe A**) déclare trois types d'objets :

**Les services.** Chacun des 7 services suit le même modèle. Exemple du NameNode :

```yaml
namenode:
  image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8   # image figée (reproductibilité)
  container_name: namenode       # nom fixe pour docker exec / docker logs
  hostname: namenode             # nom DNS sur le réseau hadoop-net
  restart: unless-stopped        # redémarrage automatique après un crash
  ports:
    - "9870:9870"                # UI HDFS publiée sur l'hôte
    - "9000:9000"                # RPC HDFS
  volumes:
    - hadoop_namenode:/hadoop/dfs/name   # métadonnées persistantes
  environment:
    - CLUSTER_NAME=framework-big-data    # utilisé au formatage initial
  env_file:
    - ./hadoop.env               # configuration commune à tous les démons
  networks:
    - hadoop-net
```

Les points importants à retenir :

- **Version figée** (`2.0.0-hadoop3.2.1-java8`) : jamais de `latest`, pour que le déploiement soit identique d'une machine à l'autre.
- **`hostname`** : indispensable, car Hadoop identifie ses nœuds par nom d'hôte.
- **`SERVICE_PRECONDITION`** (DataNodes, YARN) : liste des ports attendus avant démarrage (cf. section 3.4).
- **`env_file`** : tous les conteneurs partagent `hadoop.env`, ce qui garantit une configuration cohérente du cluster.

**Le réseau.** Un réseau bridge nommé explicitement `hadoop-net`, afin que d'autres conteneurs (par exemple Spark au Livrable 3) puissent le rejoindre.

**Les volumes.** Quatre volumes nommés (`hadoop_namenode`, `hadoop_datanode1`, `hadoop_datanode2`, `hadoop_historyserver`) : les données HDFS **survivent** à l'arrêt et à la suppression des conteneurs. Seule la commande `docker compose down -v` les efface.

## 5.3 Le fichier `hadoop.env`

Les images `bde2020` génèrent les fichiers XML de Hadoop au démarrage à partir de variables d'environnement. La convention de nommage est :

| Préfixe | Fichier généré |
|---|---|
| `CORE_CONF_` | `core-site.xml` |
| `HDFS_CONF_` | `hdfs-site.xml` |
| `YARN_CONF_` | `yarn-site.xml` |
| `MAPRED_CONF_` | `mapred-site.xml` |

Dans le nom de la propriété, `_` devient `.` et `___` (triple) devient `-`. Ainsi `HDFS_CONF_dfs_replication=2` produit la propriété `dfs.replication = 2`, et `YARN_CONF_yarn_log___aggregation___enable` produit `yarn.log-aggregation-enable`.

Paramètres essentiels (listing complet en **annexe B**) :

| Propriété | Valeur | Justification |
|---|---|---|
| `fs.defaultFS` | `hdfs://namenode:9000` | Adresse du NameNode pour tous les clients |
| `dfs.replication` | `2` | Une copie sur chacun des 2 DataNodes |
| `dfs.blocksize` | `134217728` (128 Mo) | Valeur standard de Hadoop 3 |
| `dfs.permissions.enabled` | `false` | Simplifie l'usage pédagogique (pas de gestion d'utilisateurs) |
| `dfs.namenode.datanode.registration.ip-hostname-check` | `false` | Évite le rejet des DataNodes dont l'IP Docker ne se résout pas en sens inverse |
| `yarn.resourcemanager.hostname` | `resourcemanager` | Adresse du maître YARN |
| `yarn.nodemanager.resource.memory-mb` | `1536` | Mémoire offerte par chaque NodeManager |
| `yarn.nodemanager.resource.cpu-vcores` | `1` | vCPU offert par chaque NodeManager |
| `yarn.nodemanager.aux-services` | `mapreduce_shuffle` | Service de *shuffle* requis par MapReduce |
| `mapreduce.framework.name` | `yarn` | Les jobs MapReduce s'exécutent sur YARN |
| `mapreduce.map.memory.mb` / `reduce.memory.mb` | `512` | Taille d'un conteneur de tâche |
| `mapreduce.map.java.opts` | `-Xmx410m` | Tas Java ≈ 80 % du conteneur (marge hors tas) |

**Calcul de capacité :** chaque NodeManager offre 1 536 Mo, soit 3 conteneurs de 512 Mo ; le cluster peut donc exécuter jusqu'à 6 tâches de 512 Mo, ou 1 ApplicationMaster + plusieurs tâches *map/reduce* en parallèle, avec une contrainte de 1 vCPU par nœud.

## 5.4 Lancement du cluster

Depuis la racine du dépôt :

```powershell
PS> docker compose -f docker/docker-compose.yml up -d
```

Au premier lancement, Docker télécharge les 5 images (~1,5 Go au total), crée le réseau `hadoop-net`, les 4 volumes, puis démarre les conteneurs dans l'ordre décrit en section 3.4. Le NameNode **formate automatiquement** HDFS lors de son premier démarrage (volume vide).

Il faut compter **environ 60 secondes** avant que tous les services aient passé leurs préconditions et soient marqués `healthy`.

Commandes de cycle de vie :

```powershell
PS> docker compose -f docker/docker-compose.yml stop      # arrêt (données conservées)
PS> docker compose -f docker/docker-compose.yml start     # redémarrage
PS> docker compose -f docker/docker-compose.yml down      # suppression des conteneurs (volumes conservés)
PS> docker compose -f docker/docker-compose.yml down -v   # suppression totale, y compris les données HDFS
PS> docker compose -f docker/docker-compose.yml logs -f namenode   # suivre les journaux d'un service
```

# 6. Vérification du déploiement

## 6.1 État des conteneurs

```powershell
PS> docker compose -f docker/docker-compose.yml ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"
```

```
NAME              STATUS                    PORTS
datanode1         Up 52 minutes (healthy)   9864/tcp
datanode2         Up 52 minutes (healthy)   9864/tcp
historyserver     Up 51 minutes (healthy)   0.0.0.0:8188->8188/tcp
namenode          Up 52 minutes (healthy)   0.0.0.0:9000->9000/tcp, 0.0.0.0:9870->9870/tcp
nodemanager1      Up 51 minutes (healthy)   8042/tcp
nodemanager2      Up 51 minutes (healthy)   8042/tcp
resourcemanager   Up 52 minutes (healthy)   0.0.0.0:8088->8088/tcp
```

Les **7 conteneurs** sont à l'état `Up (healthy)` : les images `bde2020` embarquent un *healthcheck* qui interroge périodiquement le port Web de chaque démon. On observe aussi que seuls les ports 9000, 9870, 8088 et 8188 sont publiés sur l'hôte (`0.0.0.0:...`), les autres restant internes au réseau `hadoop-net`.

## 6.2 Interfaces Web

### Interface du NameNode — `http://localhost:9870`

<figure markdown="1">
![Interface NameNode - Overview](screenshots/namenode-overview.png)
<figcaption>Figure 2 — Page d'accueil du NameNode : version 3.2.1, état « active », 2 Live Nodes, 0 Dead Nodes</figcaption>
</figure>

La page *Overview* confirme que le NameNode `namenode:9000` est **actif**, que le mode sans échec (*Safemode*) est désactivé et que **2 DataNodes sont vivants** (*Live Nodes : 2*). La capacité configurée (1,97 To) correspond à la somme des disques vus par les deux DataNodes (ils partagent physiquement le disque de la VM WSL2, d'où une capacité apparente élevée).

<figure markdown="1">
![Interface NameNode - Datanodes](screenshots/namenode-datanodes.png)
<figcaption>Figure 3 — Onglet Datanodes : datanode1 et datanode2 « In service »</figcaption>
</figure>

L'onglet *Datanodes* liste `datanode1:9866` et `datanode2:9866`, tous deux **In service** (coche verte), avec un dernier contact de 0 s (heartbeat récent) et le même nombre de blocs — signe que la réplication à 2 fonctionne.

### Interface du ResourceManager — `http://localhost:8088`

<figure markdown="1">
![Interface YARN - Nodes](screenshots/yarn-nodes.png)
<figcaption>Figure 4 — ResourceManager YARN : 2 NodeManagers actifs, 3 Go de mémoire et 2 vCores au total</figcaption>
</figure>

La page *Nodes* du ResourceManager indique **2 Active Nodes** (`nodemanager1`, `nodemanager2`) à l'état `RUNNING`. Les métriques globales confirment la configuration de `hadoop.env` : **Memory Total = 3 Go** (2 × 1,5 Go) et **VCores Total = 2** (2 × 1). Le planificateur actif est le *Capacity Scheduler*.

### Interface du HistoryServer — `http://localhost:8188`

<figure markdown="1">
![Interface HistoryServer](screenshots/historyserver.png)
<figcaption>Figure 5 — HistoryServer : historique des applications (vide tant qu'aucun job n'a été exécuté)</figcaption>
</figure>

## 6.3 Tests HDFS

Nous ouvrons un shell dans le NameNode, puis effectuons les opérations de base :

```powershell
PS> docker exec -it namenode bash
```

```bash
# echo 'Bonjour HDFS - test de replication' > /tmp/test.txt   # fichier local au conteneur
# hdfs dfs -mkdir -p /test                                     # création d'un répertoire HDFS
# hdfs dfs -put -f /tmp/test.txt /test/                        # copie local -> HDFS
# hdfs dfs -ls /test                                           # listing
Found 1 items
-rw-r--r--   2 root supergroup         35 2026-12-07 00:27 /test/test.txt
# hdfs dfs -cat /test/test.txt                                 # lecture depuis HDFS
Bonjour HDFS - test de replication
```

Dans la sortie de `-ls`, la **2<sup>e</sup> colonne (`2`) est le facteur de réplication** du fichier : HDFS a bien appliqué la valeur `dfs.replication = 2` définie dans `hadoop.env`.

## 6.4 Vérification de la réplication

La commande `hdfs fsck` interroge le NameNode sur l'état des blocs d'un fichier :

```bash
# hdfs fsck /test/test.txt -files -blocks -locations
```

```
/test/test.txt 35 bytes, replicated: replication=2, 1 block(s):  OK
0. BP-88056740-172.18.0.2-1796600116398:blk_1073741830_1006 len=35 Live_repl=2
   [DatanodeInfoWithStorage[172.18.0.3:9866,DS-9e9d2795-...,DISK],
    DatanodeInfoWithStorage[172.18.0.4:9866,DS-3c7b0f12-...,DISK]]

Status: HEALTHY
 Number of data-nodes:  2
 Number of racks:       1
 Total blocks (validated):      1 (avg. block size 35 B)
 Minimally replicated blocks:   1 (100.0 %)
 Under-replicated blocks:       0 (0.0 %)
 Default replication factor:    2
 Average block replication:     2.0
 Missing blocks:                0
 Corrupt blocks:                0

The filesystem under path '/test/test.txt' is HEALTHY
```

Interprétation :

- le fichier occupe **1 bloc** (35 octets, bien inférieur à 128 Mo) ;
- `Live_repl=2` : le bloc possède **deux répliques vivantes** ;
- les deux emplacements `172.18.0.3` et `172.18.0.4` correspondent aux deux DataNodes distincts (adresses du réseau `hadoop-net`) ;
- `Under-replicated blocks: 0`, `Missing blocks: 0`, statut **HEALTHY**.

Le rapport global du cluster confirme la présence des deux DataNodes :

```bash
# hdfs dfsadmin -report
Configured Capacity: 2162202353664 (1.97 TB)
DFS Remaining: 2045173735424 (1.86 TB)
Under replicated blocks: 0
Missing blocks: 0
-------------------------------------------------
Live datanodes (2):
Name: 172.18.0.3:9866 (datanode2.hadoop-net)
...
Name: 172.18.0.4:9866 (datanode1.hadoop-net)
...
```

## 6.5 Test de tolérance aux pannes (facultatif)

Pour illustrer l'intérêt de la réplication, on peut arrêter un DataNode et relire le fichier :

```powershell
PS> docker stop datanode2
PS> docker exec namenode hdfs dfs -cat /test/test.txt
Bonjour HDFS - test de replication          # lecture réussie grâce à la réplique sur datanode1
PS> docker start datanode2
```

Le NameNode considère un DataNode comme mort après environ **10 minutes et 30 secondes** sans heartbeat ; il planifie alors la re-réplication des blocs concernés. Avec seulement deux DataNodes, la re-réplication est impossible tant que `datanode2` est arrêté (il n'existe pas de troisième nœud) : les blocs sont signalés *under-replicated* puis redeviennent sains dès son redémarrage.

# 7. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| Un DataNode n'apparaît pas dans *Live Nodes* ; ses journaux contiennent `Incompatible clusterIDs` | Le NameNode a été reformaté (volume recréé) alors que le volume du DataNode a conservé l'ancien identifiant de cluster | `docker compose down -v` puis `docker compose up -d` (**efface les données HDFS** : à faire uniquement avant le chargement des données réelles) |
| Un conteneur reste `starting` / `unhealthy` | Une `SERVICE_PRECONDITION` n'est pas satisfaite (service amont absent) | `docker compose logs <service>` ; vérifier que le NameNode est `healthy` puis `docker compose restart <service>` |
| `Name node is in safe mode` lors d'un `-put` | Au démarrage, le NameNode attend les *block reports* des DataNodes | Patienter 30 s, ou `hdfs dfsadmin -safemode leave` |
| Windows très lent, conteneurs tués (`Exited (137)`) | Mémoire insuffisante (OOM) | Vérifier `.wslconfig` ; réduire `yarn.nodemanager.resource.memory-mb` à 1024 dans `hadoop.env`, puis `docker compose up -d` |
| `http://localhost:9870` ne répond pas | Conteneur pas encore prêt, ou port déjà utilisé par une autre application | `docker compose ps` ; `netstat -ano | findstr 9870` |
| `Bind for 0.0.0.0:9000 failed: port is already allocated` | Port 9000 occupé sur l'hôte | Libérer le port, ou modifier le mapping `"9001:9000"` dans le compose |
| Job YARN bloqué à l'état `ACCEPTED` | Pas assez de mémoire libre pour l'ApplicationMaster | Vérifier sur `:8088` que les 2 NodeManagers sont actifs ; réduire la mémoire demandée par les tâches |
| Après redémarrage, `fsck` signale des blocs manquants | État incohérent conservé par Docker Desktop | `docker compose restart datanode1 datanode2` ; en dernier recours `down -v && up -d` |

**Réflexe de diagnostic :** dans la quasi-totalité des cas, `docker compose ps` puis `docker compose logs --tail 50 <service>` suffisent à identifier le problème.

# 8. Conclusion

Nous avons mis en place un cluster Hadoop 3.2.1 complet sur un poste Windows, à l'aide de Docker Desktop et de WSL2. Le cluster comprend **1 NameNode et 2 DataNodes** pour la couche de stockage HDFS, complétés par une couche de calcul YARN (1 ResourceManager, 2 NodeManagers) et un serveur d'historique.

Les vérifications réalisées démontrent que :

- les 7 conteneurs démarrent automatiquement et dans le bon ordre grâce à `depends_on` et `SERVICE_PRECONDITION` ;
- les deux DataNodes sont enregistrés auprès du NameNode et les deux NodeManagers auprès du ResourceManager ;
- HDFS applique le **facteur de réplication 2** : chaque bloc est stocké sur les deux DataNodes, comme le montre `hdfs fsck` (`Live_repl=2`, statut HEALTHY).

L'approche par conteneurs présente trois avantages majeurs : **reproductibilité** (deux fichiers texte décrivent tout le cluster), **isolation** (un démon par conteneur) et **portabilité** (le même déploiement fonctionne sur tout poste disposant de Docker). Sa principale limite est que tous les « nœuds » partagent le même matériel physique : le cluster démontre le fonctionnement distribué de Hadoop, mais pas un gain de performance réel.

Ce cluster constitue la base des livrables suivants : chargement du jeu de données NYC Yellow Taxi dans HDFS et analyse descriptive par MapReduce (Livrable 2), puis traitement en temps réel et apprentissage automatique avec Spark (Livrable 3).

# Annexe A — `docker-compose.yml` complet

```yaml
services:
  namenode:
    image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
    container_name: namenode
    hostname: namenode
    restart: unless-stopped
    ports:
      - "9870:9870"
      - "9000:9000"
    volumes:
      - hadoop_namenode:/hadoop/dfs/name
    environment:
      - CLUSTER_NAME=framework-big-data
    env_file:
      - ./hadoop.env
    networks:
      - hadoop-net

  datanode1:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    container_name: datanode1
    hostname: datanode1
    restart: unless-stopped
    volumes:
      - hadoop_datanode1:/hadoop/dfs/data
    environment:
      - SERVICE_PRECONDITION=namenode:9870
    env_file:
      - ./hadoop.env
    depends_on:
      - namenode
    networks:
      - hadoop-net

  datanode2:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    container_name: datanode2
    hostname: datanode2
    restart: unless-stopped
    volumes:
      - hadoop_datanode2:/hadoop/dfs/data
    environment:
      - SERVICE_PRECONDITION=namenode:9870
    env_file:
      - ./hadoop.env
    depends_on:
      - namenode
    networks:
      - hadoop-net

  resourcemanager:
    image: bde2020/hadoop-resourcemanager:2.0.0-hadoop3.2.1-java8
    container_name: resourcemanager
    hostname: resourcemanager
    restart: unless-stopped
    ports:
      - "8088:8088"
    environment:
      - SERVICE_PRECONDITION=namenode:9000 namenode:9870 datanode1:9864 datanode2:9864
    env_file:
      - ./hadoop.env
    depends_on:
      - namenode
      - datanode1
      - datanode2
    networks:
      - hadoop-net

  nodemanager1:
    image: bde2020/hadoop-nodemanager:2.0.0-hadoop3.2.1-java8
    container_name: nodemanager1
    hostname: nodemanager1
    restart: unless-stopped
    environment:
      - SERVICE_PRECONDITION=namenode:9000 namenode:9870 datanode1:9864 resourcemanager:8088
    env_file:
      - ./hadoop.env
    depends_on:
      - resourcemanager
    networks:
      - hadoop-net

  nodemanager2:
    image: bde2020/hadoop-nodemanager:2.0.0-hadoop3.2.1-java8
    container_name: nodemanager2
    hostname: nodemanager2
    restart: unless-stopped
    environment:
      - SERVICE_PRECONDITION=namenode:9000 namenode:9870 datanode2:9864 resourcemanager:8088
    env_file:
      - ./hadoop.env
    depends_on:
      - resourcemanager
    networks:
      - hadoop-net

  historyserver:
    image: bde2020/hadoop-historyserver:2.0.0-hadoop3.2.1-java8
    container_name: historyserver
    hostname: historyserver
    restart: unless-stopped
    ports:
      - "8188:8188"
    environment:
      - SERVICE_PRECONDITION=resourcemanager:8088
    env_file:
      - ./hadoop.env
    volumes:
      - hadoop_historyserver:/hadoop/yarn/timeline
    depends_on:
      - resourcemanager
    networks:
      - hadoop-net

networks:
  hadoop-net:
    driver: bridge
    name: hadoop-net

volumes:
  hadoop_namenode:
  hadoop_datanode1:
  hadoop_datanode2:
  hadoop_historyserver:
```

# Annexe B — `hadoop.env` complet

```ini
# CORE (core-site.xml)
CORE_CONF_fs_defaultFS=hdfs://namenode:9000
CORE_CONF_hadoop_http_staticuser_user=root
CORE_CONF_hadoop_proxyuser_hue_hosts=*
CORE_CONF_hadoop_proxyuser_hue_groups=*
CORE_CONF_io_compression_codecs=org.apache.hadoop.io.compress.SnappyCodec

# HDFS (hdfs-site.xml)
HDFS_CONF_dfs_webhdfs_enabled=true
HDFS_CONF_dfs_permissions_enabled=false
HDFS_CONF_dfs_namenode_datanode_registration_ip___hostname___check=false
HDFS_CONF_dfs_replication=2
HDFS_CONF_dfs_blocksize=134217728

# YARN (yarn-site.xml)
YARN_CONF_yarn_log___aggregation___enable=true
YARN_CONF_yarn_log_server_url=http://historyserver:8188/applicationhistory/logs/
YARN_CONF_yarn_resourcemanager_recovery_enabled=true
YARN_CONF_yarn_resourcemanager_store_class=org.apache.hadoop.yarn.server.resourcemanager.recovery.FileSystemRMStateStore
YARN_CONF_yarn_resourcemanager_scheduler_class=org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.CapacityScheduler
YARN_CONF_yarn_scheduler_capacity_root_default_maximum___allocation___mb=4096
YARN_CONF_yarn_scheduler_capacity_root_default_maximum___allocation___vcores=2
YARN_CONF_yarn_resourcemanager_fs_state___store_uri=/rmstate
YARN_CONF_yarn_resourcemanager_system___metrics___publisher_enabled=true
YARN_CONF_yarn_resourcemanager_hostname=resourcemanager
YARN_CONF_yarn_resourcemanager_address=resourcemanager:8032
YARN_CONF_yarn_resourcemanager_scheduler_address=resourcemanager:8030
YARN_CONF_yarn_resourcemanager_resource___tracker_address=resourcemanager:8031
YARN_CONF_yarn_timeline___service_enabled=true
YARN_CONF_yarn_timeline___service_generic___application___history_enabled=true
YARN_CONF_yarn_timeline___service_hostname=historyserver
YARN_CONF_yarn_nodemanager_aux___services=mapreduce_shuffle
YARN_CONF_yarn_nodemanager_resource_memory___mb=1536
YARN_CONF_yarn_nodemanager_resource_cpu___vcores=1

# MAPREDUCE (mapred-site.xml)
MAPRED_CONF_mapreduce_framework_name=yarn
MAPRED_CONF_mapred_child_java_opts=-Xmx512m
MAPRED_CONF_mapreduce_map_memory_mb=512
MAPRED_CONF_mapreduce_reduce_memory_mb=512
MAPRED_CONF_mapreduce_map_java_opts=-Xmx410m
MAPRED_CONF_mapreduce_reduce_java_opts=-Xmx410m
MAPRED_CONF_yarn_app_mapreduce_am_env=HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1/
MAPRED_CONF_mapreduce_map_env=HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1/
MAPRED_CONF_mapreduce_reduce_env=HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1/
```

# Annexe C — Commandes HDFS utiles

| Commande | Effet |
|---|---|
| `hdfs dfs -ls /chemin` | Lister un répertoire |
| `hdfs dfs -ls -R /` | Lister récursivement |
| `hdfs dfs -mkdir -p /a/b` | Créer des répertoires (avec parents) |
| `hdfs dfs -put fichier /dest` | Copier un fichier local vers HDFS (`-f` pour écraser) |
| `hdfs dfs -get /src fichier` | Copier un fichier HDFS vers le système local |
| `hdfs dfs -cat /fichier` | Afficher le contenu |
| `hdfs dfs -tail /fichier` | Afficher le dernier kilo-octet |
| `hdfs dfs -du -h /chemin` | Taille occupée (lisible) |
| `hdfs dfs -rm -r /chemin` | Supprimer (récursivement) |
| `hdfs dfs -setrep -w 2 /fichier` | Modifier le facteur de réplication d'un fichier |
| `hdfs dfs -getmerge /out fichier` | Fusionner les fichiers `part-*` d'une sortie MapReduce |
| `hdfs fsck / -files -blocks -locations` | Vérifier l'état et l'emplacement des blocs |
| `hdfs dfsadmin -report` | Rapport de capacité et liste des DataNodes |
| `hdfs dfsadmin -safemode get` / `leave` | Consulter / quitter le mode sans échec |
| `yarn node -list` | Lister les NodeManagers |
| `yarn application -list -appStates ALL` | Lister les applications YARN |
| `yarn logs -applicationId <id>` | Journaux agrégés d'une application |

Copie de fichiers entre Windows et le conteneur NameNode :

```powershell
PS> docker cp data/fichier.csv namenode:/tmp/       # hôte -> conteneur
PS> docker cp namenode:/tmp/resultat.txt .          # conteneur -> hôte
```
