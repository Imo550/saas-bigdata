# Partie 1 — Mise en place du cluster et positionnement

## Rôle des composants dans notre déploiement

| Composant | Où il tourne chez nous | Rôle |
|---|---|---|
| **Driver** | Conteneur `jupyter` (noyau Python du notebook et sa JVM) | Exécute notre programme, construit le DAG, le découpe en stages puis en tâches, et envoie ces tâches aux executors. |
| **SparkContext** | Dans le driver, accessible par `spark.sparkContext` | Point d'entrée vers le cluster : il se connecte à `spark://spark-master:7077`, demande des ressources et crée les RDD. La SparkSession l'enveloppe et ajoute l'API DataFrame/SQL. |
| **Cluster Manager** | Conteneur `spark-master` (mode standalone) | Connaît les ressources disponibles (2 Workers, 4 cœurs, 4 Go) et les attribue aux applications. Il n'exécute aucun calcul. |
| **Executors** | Un par Worker, dans `spark-worker-1` et `spark-worker-2` | Processus JVM de 2 cœurs et 1 Go qui exécutent les tâches, gardent les données en cache et renvoient les résultats au driver. |

Un **Worker** est la machine (ici un conteneur) qui offre des ressources. Un **executor** est le processus lancé sur ce Worker pour une application donnée, et il disparaît avec elle.

Déroulement : le driver crée le SparkContext, qui contacte le Master. Le Master demande à chaque Worker de lancer un executor. Les executors s'enregistrent ensuite directement auprès du driver, qui leur envoie les tâches sans repasser par le Master.

La valeur `sc.defaultParallelism = 4` correspond à 2 Workers × 2 cœurs : quatre tâches peuvent s'exécuter en même temps.

## Deux limites de MapReduce corrigées par Spark

**1. Les écritures sur disque entre les étapes.** Une analyse complexe devient en MapReduce une suite de jobs, et chacun écrit son résultat dans HDFS avant que le suivant le relise. Spark enchaîne les opérations dans un seul DAG et peut garder un jeu de données en mémoire avec `cache()`. Dans ce projet, le chiffre d'affaires par ville, le panier moyen et le top 5 des restaurants partent du même historique de 50 000 commandes, que l'on peut lire une fois puis réutiliser. PageRank et les composantes connexes (partie 6) sont itératifs : ils gagnent encore plus à ne pas repasser par le stockage à chaque itération. Spark écrit tout de même sur disque lors des shuffles.

**2. L'absence de temps réel.** MapReduce traite uniquement des fichiers complets, avec un temps de démarrage important pour chaque job. Il ne peut pas suivre un flux continu. Spark réutilise des executors déjà démarrés et propose Structured Streaming, qui traite le topic Kafka `orders` par micro-batches. Les indicateurs par ville sont ainsi mis à jour en quelques secondes, avec la même API DataFrame que le batch des parties 2 et 3.

## Preuves

- `captures/p1_spark_master.png` : interface du Master avec 2 Workers à l'état ALIVE
- `captures/p1_minio_lake.png` : console MinIO avec le bucket `lake`
- `captures/p1_session.png` : version, master, appName et nombre de cœurs
