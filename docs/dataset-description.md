# Description du jeu de données — NYC Yellow Taxi Trip Records

## Source

| Élément | Valeur |
|---|---|
| Producteur | NYC Taxi & Limousine Commission (TLC), ville de New York |
| Page officielle | `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page` |
| Fichier utilisé | `yellow_tripdata_2024-01.parquet` (janvier 2024) |
| URL de téléchargement | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet` |
| Table de correspondance des zones | `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv` (265 zones) |
| Licence | Données publiques (NYC Open Data), sans authentification |

Chaque ligne correspond à **une course de taxi jaune** à New York : horodatage de prise en charge et de dépose, zones de départ et d'arrivée, distance, nombre de passagers, mode de paiement et décomposition détaillée du prix. Les données sont transmises à la TLC par les fournisseurs de taximètres (*Technology Service Providers*).

## Préparation

Depuis 2022, la TLC ne publie plus ses données qu'au format **Parquet** (binaire, en colonnes). Or Hadoop Streaming transmet aux *mappers* des **lignes de texte** sur l'entrée standard. Le script `batch/prepare_dataset.py` convertit donc le fichier, une seule fois, en CSV :

1. lecture du Parquet avec `pandas` / `pyarrow` ;
2. suppression de **18 lignes** dont la date de prise en charge est hors de janvier 2024 (erreurs d'horloge des taximètres : dates de 2002, 2009...) ;
3. écriture de `data/taxi_sample.csv` avec une **ligne d'en-tête** et des dates au format `YYYY-MM-DD HH:MM:SS`.

## Volumétrie

| Indicateur | Valeur |
|---|---|
| Lignes brutes (Parquet) | 2 964 624 |
| Lignes retenues (CSV) | **2 964 606** |
| Colonnes | 19 |
| Taille Parquet | 47,6 Mo |
| Taille CSV | **288,3 Mo** |
| Période couverte | du 2024-01-01 00:00:00 au 2024-01-31 23:59:55 |
| Zones de prise en charge distinctes | 260 |
| Blocs HDFS (128 Mo) | **3** (128 Mo + 128 Mo + 32 Mo) |

Le passage de 47,6 Mo (Parquet compressé) à 288,3 Mo (CSV texte) illustre le gain de stockage des formats colonnes. Avec une taille de bloc de 128 Mo, le fichier CSV est découpé en **3 blocs HDFS** : un job MapReduce lancera donc **3 tâches *map*** en parallèle, une par bloc (*input split*).

## Schéma

| # | Colonne | Type | Description |
|---|---|---|---|
| 0 | `VendorID` | entier | Fournisseur du taximètre (1 = Creative Mobile Technologies, 2 = Curb Mobility, 6 = Myle Technologies — 260 courses) |
| 1 | `tpep_pickup_datetime` | date-heure | Date et heure de prise en charge |
| 2 | `tpep_dropoff_datetime` | date-heure | Date et heure de dépose |
| 3 | `passenger_count` | entier (nullable) | Nombre de passagers (saisi par le chauffeur) |
| 4 | `trip_distance` | réel | Distance parcourue en miles (taximètre) |
| 5 | `RatecodeID` | entier (nullable) | Tarif appliqué (1 standard, 2 JFK, 3 Newark, 4 Nassau/Westchester, 5 négocié, 6 groupe, 99 inconnu) |
| 6 | `store_and_fwd_flag` | caractère | `Y` si la course a été stockée puis transmise plus tard (pas de connexion) |
| 7 | `PULocationID` | entier | Zone TLC de prise en charge (1 à 265) |
| 8 | `DOLocationID` | entier | Zone TLC de dépose |
| 9 | `payment_type` | entier | Mode de paiement (voir ci-dessous) |
| 10 | `fare_amount` | réel ($) | Prix de la course calculé par le taximètre (temps + distance) |
| 11 | `extra` | réel ($) | Suppléments (heure de pointe, nuit) |
| 12 | `mta_tax` | réel ($) | Taxe MTA de 0,50 $ |
| 13 | `tip_amount` | réel ($) | Pourboire (renseigné automatiquement pour les paiements par carte uniquement) |
| 14 | `tolls_amount` | réel ($) | Péages |
| 15 | `improvement_surcharge` | réel ($) | Surtaxe d'amélioration (1,00 $) |
| 16 | `total_amount` | réel ($) | Montant total facturé (hors pourboire en espèces) |
| 17 | `congestion_surcharge` | réel ($) | Surtaxe de congestion de Manhattan |
| 18 | `Airport_fee` | réel ($) | Frais de prise en charge aux aéroports LaGuardia et JFK |

Les numéros de colonnes (0 à 18) sont ceux utilisés par les *mappers* après découpage de la ligne par `line.split(",")`.

### Codes de `payment_type`

| Code | Signification | Nombre de courses | Part |
|---|---|---|---|
| 0 | Inconnu / course à tarif flexible (*Flex Fare*) | 140 162 | 4,7 % |
| 1 | Carte bancaire | 2 319 036 | 78,2 % |
| 2 | Espèces | 439 185 | 14,8 % |
| 3 | Sans frais (*No charge*) | 19 595 | 0,7 % |
| 4 | Litige (*Dispute*) | 46 628 | 1,6 % |

## Statistiques descriptives

| Variable | Moyenne | Écart-type | Min | Q1 | Médiane | Q3 | Max |
|---|---|---|---|---|---|---|---|
| `fare_amount` ($) | 18,18 | 18,95 | −899,00 | 8,60 | 12,80 | 20,50 | 5 000,00 |
| `trip_distance` (miles) | 3,65 | 225,46 | 0,00 | 1,00 | 1,68 | 3,11 | 312 722,30 |
| `passenger_count` | 1,34 | 0,85 | 0 | 1 | 1 | 1 | 9 |
| `tip_amount` ($) | 3,34 | 3,90 | −80,00 | 1,00 | 2,70 | 4,12 | 428,00 |
| `total_amount` ($) | 26,80 | 23,39 | −900,00 | 15,38 | 20,10 | 28,56 | 5 000,00 |

## Qualité des données

- **Valeurs manquantes :** 140 162 lignes (4,7 %) n'ont ni `passenger_count`, ni `RatecodeID`, ni `store_and_fwd_flag`, ni `congestion_surcharge`, ni `Airport_fee`. Ce sont les courses `payment_type = 0`, enregistrées par un circuit différent.
- **Montants négatifs :** des `fare_amount` négatifs (jusqu'à −899 $) correspondent à des remboursements ou annulations, principalement pour les paiements en litige. Les analyses portant sur les prix ne retiennent que les montants strictement positifs.
- **Valeurs aberrantes :** des distances de plusieurs milliers de miles et des courses de 5 000 $ sont des erreurs de saisie. La médiane (1,68 mile, 12,80 $) est beaucoup plus représentative que la moyenne. Le modèle d'apprentissage automatique (Livrable 3) filtre ces valeurs (prix entre 2,50 $ et 200 $, distance entre 0 et 100 miles).
- **Biais connu :** `tip_amount` vaut presque toujours 0 pour les paiements en espèces, car le pourboire en liquide n'est pas enregistré par le taximètre.
