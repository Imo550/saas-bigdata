"""Partie 4 : Structured Streaming depuis Kafka.

Trois demonstrations, a lancer une par une (Ctrl+C pour arreter) :

  python3 streaming/partie4_streaming.py brut       flux brut en console (append) + copie JSON dans Bronze
  python3 streaming/partie4_streaming.py comptage   commandes par ville et par statut (complete)
  python3 streaming/partie4_streaming.py watermark  effet du watermark de 10 minutes sur les retards (update)

Le modele est toujours le meme :  source (readStream) -> transformations -> sink (writeStream).
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

BRONZE = "s3a://lake/bronze/orders_raw"
CHECKPOINTS = "s3a://lake/checkpoints/partie4"

# Meme schema que dans la partie 3
SCHEMA = StructType([
    StructField("order_id",      StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id",   StringType()),
    StructField("city",          StringType()),
    StructField("status",        StringType()),
    StructField("amount_mad",    DoubleType()),
    StructField("items_count",   IntegerType()),
    StructField("distance_km",   DoubleType()),
    StructField("courier_id",    StringType()),
    StructField("event_time",    TimestampType()),
])


def creer_session(demo):
    spark = (
        SparkSession.builder
        .master("spark://spark-master:7077")
        .appName(f"Partie4-{demo}")
        .config("spark.executor.memory", "1g")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "4")     # fixe au premier lancement du checkpoint
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def lire_kafka(spark, depart):
    """SOURCE. Chaque ligne a les colonnes key, value, topic, partition, offset, timestamp."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "orders")
        .option("startingOffsets", depart)               # utilise seulement s'il n'y a pas de checkpoint
        .option("maxOffsetsPerTrigger", 5000)            # limite la taille d'un micro-batch
        .load()
    )


def typer(kafka):
    """TRANSFORMATION. value (octets) -> texte -> colonnes typees."""
    return (
        kafka
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("c"),
                F.col("timestamp").alias("arrivee"), "partition", "offset")
        .select("c.*", "arrivee", "partition", "offset")
        .filter(F.col("order_id").isNotNull())           # JSON illisible -> colonnes nulles
        .withColumn("retard_min",
                    F.round((F.col("arrivee").cast("double") - F.col("event_time").cast("double")) / 60, 1))
    )


def demo_brut(spark, trigger):
    kafka = lire_kafka(spark, "latest")
    console = (
        typer(kafka)
        .select("partition", "offset", "order_id", "city", "status", "amount_mad", "event_time", "retard_min")
        .writeStream.queryName("console_brut")
        .format("console").option("numRows", 8).option("truncate", False)
        .outputMode("append")
        .trigger(processingTime=trigger)
        .start()
    )
    # En parallele : copie fidele de Kafka. On garde le JSON d'origine dans "value", sans le modifier,
    # avec sa partition et son offset pour savoir exactement d'ou il vient.
    bronze = (
        lire_kafka(spark, "earliest")
        .select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                "topic", "partition", "offset", "timestamp")
        .coalesce(1)                                     # un seul fichier par micro-batch
        .writeStream.queryName("bronze")
        .format("json").option("path", BRONZE)
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_orders_raw")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )
    return [console, bronze]


def demo_comptage(spark, trigger):
    nb = lambda statut: F.sum((F.col("status") == statut).cast("int")).alias(statut)
    tableau = (
        typer(lire_kafka(spark, "earliest"))
        .groupBy("city")
        .agg(nb("CREATED"), nb("PICKED_UP"), nb("DELIVERED"), nb("CANCELLED"), F.count("*").alias("TOTAL"))
        .orderBy(F.desc("TOTAL"))                        # le tri n'est permis qu'en mode complete
    )
    return [
        tableau.writeStream.queryName("comptage")
        .format("console").option("truncate", False)
        .option("checkpointLocation", f"{CHECKPOINTS}/comptage")
        .outputMode("complete")
        .trigger(processingTime=trigger)
        .start()
    ]


def demo_watermark(spark, trigger):
    commandes = typer(lire_kafka(spark, "latest"))
    par_minute = (
        commandes
        .withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "1 minute").alias("w"))
        .agg(F.count("*").alias("evenements"))
        .select(F.col("w.start").alias("minute"), "evenements")
    )
    agregation = (
        par_minute.writeStream.queryName("par_minute")
        .format("console").option("numRows", 25).option("truncate", False)
        .option("checkpointLocation", f"{CHECKPOINTS}/watermark")
        .outputMode("update")
        .trigger(processingTime=trigger)
        .start()
    )
    # Liste des evenements tres en retard, pour avoir un exemple concret a citer
    retards = (
        commandes.filter("retard_min > 12")
        .select("order_id", "status", "city", "event_time", "arrivee", "retard_min")
        .writeStream.queryName("retards")
        .format("console").option("truncate", False)
        .outputMode("append")
        .trigger(processingTime=trigger)
        .start()
    )
    return [agregation, retards]


def suivre(requetes, minutes):
    """Affiche une ligne par micro-batch termine, jusqu'a Ctrl+C."""
    vus, fin = {}, time.time() + minutes * 60 if minutes else None
    while fin is None or time.time() < fin:
        for q in requetes:
            if q.exception():
                raise q.exception()
            p = q.lastProgress
            if not p or vus.get(q.name) == p["batchId"] or p["numInputRows"] == 0:
                continue
            vus[q.name] = p["batchId"]
            ligne = (f">>> {q.name} | batch {p['batchId']} | {p['numInputRows']} evenements"
                     f" | {p['durationMs'].get('triggerExecution', 0) / 1000:.1f} s")
            if "watermark" in p.get("eventTime", {}):
                ignorees = sum(s["numRowsDroppedByWatermark"] for s in p["stateOperators"])
                ligne += f" | watermark {p['eventTime']['watermark'][11:19]} | {ignorees} lignes ignorees"
            print(ligne, flush=True)
        time.sleep(1)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("demo", choices=["brut", "comptage", "watermark"])
    a.add_argument("--trigger", default="15 seconds", help="duree d'un micro-batch")
    a.add_argument("--minutes", type=float, default=0, help="arret automatique (0 = Ctrl+C)")
    args = a.parse_args()

    spark = creer_session(args.demo)
    requetes = {"brut": demo_brut, "comptage": demo_comptage, "watermark": demo_watermark}[args.demo](spark, args.trigger)
    print(f"\nDemonstration '{args.demo}' lancee. Spark UI : http://127.0.0.1:4040/StreamingQuery/\n", flush=True)
    try:
        suivre(requetes, args.minutes)
    except KeyboardInterrupt:
        print("\nArret demande...")
    finally:
        for q in requetes:
            q.stop()
        spark.stop()
