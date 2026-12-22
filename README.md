# Pedali.ma — Plateforme Big Data de mobilité partagée

Projet **Écosystème Big Data 2** — EMSI 5e année, 2026–2027.
Pipeline : `producer.py → Kafka (topic trips) → Spark → MinIO (Bronze → Silver → Gold)`.

**Binôme :** Houcine MERKAZI · Chams Eddine ELHIMDI — classe 5IA / DATA

## État d'avancement

| Jalon | Contenu | Statut |
|---|---|---|
| Jalon 1 | Partie 1 (cluster), Partie 2 (RDD), Partie 3 (Spark SQL / DataFrames) | ✅ livré |
| Jalon 2 | Partie 4 (Structured Streaming) : notebook `04_structured_streaming.ipynb`. Partie 5 (pipeline Spark–Kafka, Delta Lake) : notebook `05_pipeline_production.ipynb`. Partie 6 (GraphFrames, GraphX) : notebook `06_graphes.ipynb` et `scala/graphx_analysis.scala` | ✅ livré |

**Rapport (parties 1 à 6) :** [`rapport/Rapport_Final_Pedali_Merkazi_Elhimdi.pdf`](rapport/Rapport_Final_Pedali_Merkazi_Elhimdi.pdf)

| Composant | Version | Image Docker |
|---|---|---|
| Apache Spark (standalone : 1 Master + 2 Workers) | 3.5.3 (Scala 2.12, Java 17, Python 3.10) | `spark:3.5.3-scala2.12-java17-python3-ubuntu` + couche maison |
| Apache Kafka (mode KRaft) | 3.8.0 | `apache/kafka:3.8.0` |
| MinIO (S3) + client mc | dernière version Chainguard | `cgr.dev/chainguard/minio`, `cgr.dev/chainguard/minio-client` |
| Jupyter Lab + PySpark | 4.2.5 / 3.5.3 | même image que Spark |
| Connecteurs | hadoop-aws 3.3.4, spark-sql-kafka 3.5.3, delta-spark 3.2.0 | ajoutés dans l'image |
| Graphes | GraphX 3.5.3 (inclus dans Spark), GraphFrames 0.10.1 pour Spark 3 / Scala 2.12 | jars Maven Central + `graphframes-py 0.10.1` |

> MinIO a retiré ses images officielles (`minio/minio`, `minio/mc`) de Docker Hub en septembre 2026 :
> le projet utilise les images Chainguard, gratuites et construites depuis les sources.

### Dépendances

- **Hôte** : Docker Desktop ≥ 4.x avec Docker Compose v2 (`docker compose`), aucune autre installation requise.
- **Jars ajoutés à l'image Spark** (`docker/spark/Dockerfile`) : `hadoop-aws 3.3.4`, `aws-java-sdk-bundle 1.12.262`,
  `spark-sql-kafka-0-10_2.12 3.5.3`, `spark-token-provider-kafka-0-10_2.12 3.5.3`, `kafka-clients 3.4.1`,
  `commons-pool2 2.11.1`, `delta-spark_2.12 3.2.0`, `delta-storage 3.2.0`,
  `graphframes-spark3_2.12 0.10.1`, `graphframes-graphx-spark3_2.12 0.10.1`.
- **Paquets Python** (dans l'image) : `pyspark 3.5.3` (fourni par Spark), `jupyterlab 4.2.5`, `numpy 1.26.4`,
  `pandas 2.2.3`, `pyarrow 17.0.0`, `matplotlib 3.9.2`, `kafka-python 2.0.2`.
- **Générateur** : `producer.py` n'utilise que la bibliothèque standard en mode `file` ; `kafka-python` en mode `kafka`.

Toutes les images sont **multi-architecture** : le projet fonctionne sur Mac Apple Silicon (M1/M2/M3) comme sur x86_64.

## Arborescence

```
pedali-bigdata/
├── docker-compose.yml          # Kafka, Spark Master + 2 Workers, MinIO, Jupyter
├── docker/spark/
│   ├── Dockerfile              # image commune Spark/Jupyter (+ jars S3A, Kafka, Delta)
│   └── spark-defaults.conf     # master, accès MinIO (S3A), Delta
├── producer/
│   ├── producer.py             # générateur d'événements (modes file et kafka)
│   └── gen_stations.py         # génère data/stations.json (400 stations)
├── data/
│   ├── stations.json           # référentiel statique (JSON Lines, 400 lignes)
│   ├── trips_history.jsonl     # historique généré (Partie 2, non versionné)
│   ├── timings_rdd.json        # temps RDD mesurés (Partie 2)
│   └── timings_df.json         # temps DataFrame mesurés (Partie 3)
├── notebooks/
│   ├── 01_cluster_setup.ipynb  # Partie 1 : cluster
│   ├── 02_rdd_batch.ipynb      # Partie 2 : RDD (génère aussi l'historique)
│   ├── 03_sql_dataframes.ipynb # Partie 3 : Spark SQL / DataFrames, couche Silver
│   ├── 04_structured_streaming.ipynb # Partie 4 : Kafka -> console, Bronze, watermark
│   ├── 05_pipeline_production.ipynb # Partie 5 : Silver, Gold (Delta Lake), reprise après arrêt
│   ├── 06_graphes.ipynb        # Partie 6 : GraphFrames, comparaison, rééquilibrage, cartes
│   └── pedali_commun.py        # session, schémas, producteur (Jalon 2)
├── scala/graphx_analysis.scala # Partie 6 : GraphX (degrés, PageRank, composantes, plus courts chemins)
├── verifier_jalon1.py         # ré-exécute les notebooks et contrôle les résultats
├── rapport/                    # rapport final (parties 1 à 6)
└── captures/                   # captures d'écran obligatoires (preuves)
```

## Prérequis

- Docker Desktop (Mac : *Settings → Resources → Memory* **≥ 6 Go**, CPU ≥ 4).
- Ports libres : 8080-8082 (Spark), 8888 (Jupyter), 4040-4041 (Spark UI), 9000-9001 (MinIO), 9094 (Kafka).

> Configuration fournie : réglée pour un Mac 8 Go (Workers `--memory 1536m`, `spark.executor.memory 768m`).
> Sur une machine de 16 Go ou plus, on peut passer à `2g` / `1g`.

## Lancement

```bash
# 1. Construire l'image Spark (une seule fois, ~5 min : téléchargement des jars)
docker compose build spark-master

# 2. Démarrer l'environnement
docker compose up -d

# 3. Vérifier l'initialisation (topic trips créé, bucket lake créé)
docker compose logs kafka-init minio-init
docker compose ps
```

| Interface | URL |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Workers | http://localhost:8081, http://localhost:8082 |
| Jupyter Lab | http://localhost:8888 |
| Spark UI de l'application (DAG, stages) | http://localhost:4040 (tant que la SparkSession est active) |
| Console MinIO | http://localhost:9001 (`minioadmin` / `minioadmin`) |

## Jalon 1 — exécution des notebooks

Dans Jupyter (http://localhost:8888), exécuter les notebooks **dans l'ordre**, un à la fois
(*Run → Run All Cells*), et arrêter le précédent avant de lancer le suivant
(*Kernel → Shut Down Kernel*) : chaque notebook réserve les 4 cœurs du cluster.

| Notebook | Partie | Captures pour le rapport |
|---|---|---|
| `01_cluster_setup.ipynb` | 1 — cluster | Spark Master UI (2 Workers ALIVE), console MinIO (bucket `lake`) |
| `02_rdd_batch.ipynb` | 2 — RDD | DAG et stages du job « P2 - CA par ville » (http://localhost:4040), sortie de `toDebugString` |
| `03_sql_dataframes.ipynb` | 3 — SQL / DataFrames | sortie de `explain(True)`, onglet SQL de la Spark UI (BroadcastHashJoin), DAG et stages du job « P3 - Jointure trajets x stations », dossiers `city=...` dans MinIO |

## Jalon 2 — exécution des notebooks

| Notebook | Partie | Captures pour le rapport |
|---|---|---|
| `04_structured_streaming.ipynb` | 4 — Structured Streaming (≈ 6 min) | sink console avec plusieurs micro-batches, exemple d'événement écarté par le watermark, `bronze/trips_raw/` dans MinIO |
| `05_pipeline_production.ipynb` | 5 — pipeline de production (≈ 13 min) | reprise au bon offset, comptages avant / après, `DESCRIBE HISTORY`, `kafka-consumer-groups.sh --describe`, `mc ls --recursive` |
| `06_graphes.ipynb` | 6 — GraphFrames et GraphX (≈ 4 min) | motifs, PageRank GraphX, comparaison des degrés, stations à rééquilibrer, export Parquet, cartes |

Les notebooks 04 et 05 démarrent et arrêtent eux-mêmes le producteur (journal : `data/producer.log`).
Le notebook 06 s'appuie sur la couche Silver du Jalon 1 (`02` puis `03` déjà exécutés).

**GraphFrames** est ajouté à l'image Spark : après une mise à jour du dépôt, relancer
`docker compose build spark-master && docker compose up -d`.

**GraphX (Scala)** est lancé par le notebook 06. Pour le lancer seul (aucun notebook ouvert) :

```bash
docker compose exec -T jupyter spark-shell --name Pedali-P6-GraphX -i scala/graphx_analysis.scala < /dev/null
```

### Vérification automatique (Jalon 1)

```bash
docker compose exec jupyter python3 verifier_jalon1.py
```

Ré-exécute les trois notebooks et contrôle les résultats attendus. Fermer d'abord les autres notebooks
(*Kernel → Shut Down Kernel*). Les captures de la Spark UI se font à part, depuis un notebook ouvert.

## Générateur de données

```bash
# Historique (Partie 2) : 50 000 événements -> data/trips_history.jsonl
docker compose exec jupyter python3 producer/producer.py --mode file --n 50000

# Flux temps réel (Parties 4-5) : 20 événements/s dans le topic trips
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate 20
#   depuis le Mac (hors Docker) : pip install kafka-python
#   python producer/producer.py --mode kafka --rate 20 --bootstrap localhost:9094

# Régénérer le référentiel des stations (déterministe, seed 42)
docker compose exec jupyter python3 producer/gen_stations.py
```

Le générateur est **déterministe** (`--seed 42`) : deux exécutions en mode `file` produisent le même historique.
En mode `kafka`, chaque lancement ajoute sa date et son heure aux identifiants (`T-20261222150312-00000001`) :
un redémarrage du producteur ne réutilise donc jamais un `trip_id` déjà publié, et le dédoublonnage
`(trip_id, status)` ne supprime que les vrais doublons. Le préfixe peut être imposé avec `--run-id`.

### Données produites

Événement (un par changement d'état d'un trajet) :

```json
{"trip_id": "T-00000123", "user_id": "U-00713", "vehicle_id": "V-EB-0009", "vehicle_type": "EBIKE",
 "start_station": "S-CAS-097", "end_station": "S-CAS-034", "city": "Casablanca", "status": "ENDED",
 "duration_s": 1180, "distance_km": 4.2, "battery_pct": 38, "price_mad": 18.0,
 "event_time": "2026-11-09T08:14:32Z"}
```

- Cycle de vie : `RESERVED → CANCELLED` | `RESERVED → UNLOCKED → FAULT_REPORTED` | `RESERVED → UNLOCKED → ENDED`.
- `end_station`, `duration_s`, `distance_km`, `price_mad` : renseignés uniquement pour `ENDED` ; `battery_pct` : `null` pour `BIKE`.
- Tarif : frais de déverrouillage + prix/minute (BIKE 3 + 0,30 ; EBIKE 5 + 0,65 ; SCOOTER 5 + 0,90 MAD).
- Station : `station_id, name, city, district, zone_type, capacity, latitude, longitude` ;
  `zone_type` ∈ {gare, universite, plage, centre_affaires, residentiel, tourisme}.
  La station `-001` de chaque ville est la **gare principale** (référence pour ShortestPaths, Partie 6).

### Cas réels et scénarios injectés

| Scénario | Paramètre | Comment le retrouver |
|---|---|---|
| ~5 % d'événements en retard (≤ 15 min) | `P_LATE`, `MAX_LATE_S` | `event_time` antérieur aux événements déjà reçus |
| ~2 % de doublons | `P_DUPLICATE` | même `trip_id` + même `status` |
| Flux pendulaires (UTC) | matin 06h-10h : résidentiel → centre d'affaires / gare / université ; soir 16h-20h : sens inverse | soldes nets par période (Partie 6) |
| Station qui se vide | `S-CAS-110` (Bourgogne, Casablanca) | nombreux départs, **aucune** arrivée |
| Boucle touristique Marrakech | `S-RAK-005 → S-RAK-012 → S-RAK-018 → S-RAK-005` (Jemaa el-Fna → Majorelle → Ménara) | motif triangle, même `user_id` |
| Véhicule défaillant | `V-SC-0042` (trottinette, Casablanca) | nombre de `FAULT_REPORTED` très supérieur aux autres |

## Commandes utiles

```bash
# Contenu du Data Lake
docker compose run --rm mc ls --recursive local/lake/

# Description du topic et des consumer groups
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups

# Arrêt simple
docker compose stop
# Suppression des conteneurs : les volumes (données MinIO, topic et offsets Kafka) sont conservés
docker compose down
# Remise à zéro complète : supprime AUSSI les données MinIO et Kafka
docker compose down -v
```

## Dépannage

- **Les Workers n'apparaissent pas** : `docker compose logs spark-worker-1` ; vérifier la mémoire allouée à Docker Desktop.
- **`defaultParallelism` vaut 2 au lieu de 4** : les executors n'étaient pas encore enregistrés ; relancer la cellule.
- **Application en attente (`WAITING`) dans le Master UI** : une autre SparkSession occupe les cœurs.
  Arrêter les autres notebooks (`spark.stop()` ou *Kernel → Shut Down*).
- **Erreur S3A / `Connection refused` vers minio** : `docker compose ps minio` puis `docker compose up -d minio-init`.
- **`pull access denied for minio/...`** : ancienne version du compose ; MinIO n'est plus sur Docker Hub, utiliser les images `cgr.dev/chainguard/...` de ce dépôt.
