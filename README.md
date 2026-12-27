# Plateforme Big Data pour un SaaS multi-tenant

Projet Écosystème Big Data 2 (EMSI, 2026–2027) : traitement batch et temps réel avec Spark et Kafka, puis analyse de graphes avec GraphFrames et GraphX.

```
producer.py → Kafka (orders) → Spark Structured Streaming → Bronze (JSON) / Silver (Parquet) / Gold (Delta Lake)
Graphe utilisateurs – rôles – ressources → GraphFrames (Python) et GraphX (Scala) → gold/graph_analysis
```

## Versions

| Composant | Version |
|---|---|
| Spark | 3.5.8 (Scala 2.12, Java 17, Python 3.10) |
| Kafka | 3.9.1, mode KRaft |
| Stockage S3 | Silo RELEASE.2026-11-12 (fork de MinIO) |
| hadoop-aws | 3.3.4 |
| Delta Lake | 3.3.2 |
| GraphFrames | 0.10.1 (`io.graphframes:graphframes-spark3_2.12`) |

Les images Docker officielles de MinIO ne sont plus distribuées. Silo garde la même API S3 et le même client `mc`. Les connecteurs Spark et GraphFrames sont ajoutés dans `docker/spark/Dockerfile` avec `--packages`.

## Lancement

Prérequis : Docker avec Compose, et environ 8 Go de mémoire libre.

```bash
cp -n .env.example .env
docker compose build
docker compose up -d
docker compose ps -a      # kafka-init et minio-init doivent être "Exited (0)"
```

| Interface | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Console de stockage | http://localhost:9101 (identifiants dans `.env`) |
| Jupyter | http://127.0.0.1:8888 |
| Spark UI (session active) | http://127.0.0.1:4040 |

Une seule application Spark à la fois : chaque session prend les 4 cœurs. Il faut exécuter `spark.stop()` à la fin de chaque notebook.

## Données

```bash
docker compose exec jupyter python3 producer/producer.py --mode file --n 50000
docker compose exec -T minio mc pipe local/lake/bronze/history/orders_history.jsonl < data/orders_history.jsonl
docker compose exec -T minio mc pipe local/lake/bronze/reference/restaurants.json < producer/restaurants.json
```

Les données sont simulées, avec environ 5 % de retards et 2 % de doublons.

## Parties 1 à 3 : batch

Notebooks `partie1_cluster`, `partie2_rdd` et `partie3_sql`, dans le dossier `notebooks/`.

## Parties 4 et 5 : streaming

Terminal 1, à laisser tourner :

```bash
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate 20
```

Terminal 2 :

```bash
# Partie 4 : une démonstration à la fois (Ctrl+C pour arrêter)
docker compose exec jupyter python3 streaming/partie4_streaming.py brut        # puis comptage, puis watermark

# Partie 5
docker compose exec jupyter python3 streaming/partie5_pipeline.py pipeline     # Bronze + Silver + Gold
docker compose exec jupyter python3 streaming/partie5_pipeline.py verifier     # pertes, doublons, latence
docker compose exec jupyter python3 streaming/partie5_pipeline.py gold         # table Delta et DESCRIBE HISTORY
docker compose exec jupyter python3 streaming/partie5_pipeline.py fenetres     # fenêtres sliding et session
```

## Partie 6 : graphes

```bash
docker compose exec jupyter python3 graphes/generer_graphe.py
# 1. notebook partie6a_graphframes (GraphFrames)
# 2. GraphX :
docker compose exec -T jupyter spark-shell --master spark://spark-master:7077 --executor-memory 1g \
  --conf spark.ui.showConsoleProgress=false -i graphes/partie6_graphx.scala < /dev/null
# 3. notebook partie6b_comparaison
```

## Organisation

| Dossier | Contenu |
|---|---|
| `docker/`, `docker-compose.yml` | Environnement |
| `producer/` | Générateur de commandes et référentiel des restaurants |
| `notebooks/` | Parties 1, 2, 3 et 6 |
| `streaming/` | Parties 4 et 5 |
| `graphes/` | Données du graphe et code GraphX |
| `rapport/` | Rapport PDF, notes détaillées par partie, captures |

## Arrêt

```bash
docker compose stop       # garde tout
docker compose down -v    # supprime les conteneurs et toutes les données
```
