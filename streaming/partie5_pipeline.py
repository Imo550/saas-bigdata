"""Partie 5 : pipeline de production Kafka -> Bronze (JSON) et Silver (Parquet) -> Gold (Delta Lake).

  python3 streaming/partie5_pipeline.py pipeline   Bronze + Silver + Gold en continu (Ctrl+C pour arreter)
  python3 streaming/partie5_pipeline.py fenetres   Silver + fenetre glissante + sessions des livreurs
  python3 streaming/partie5_pipeline.py verifier   offsets, pertes, doublons, latence (pipeline arrete)
  python3 streaming/partie5_pipeline.py gold       relit la table Delta et affiche DESCRIBE HISTORY

Chaque requete a son propre checkpoint : elle reprend toujours la ou elle s'est arretee.
"""
import argparse
import json
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DateType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

RESTAURANTS = "s3a://lake/bronze/reference/restaurants.json"
BRONZE = "s3a://lake/bronze/orders_raw"
SILVER = "s3a://lake/silver/orders_clean"
GOLD = "s3a://lake/gold/kpi_city_10min"
CHECKPOINTS = "s3a://lake/checkpoints"
CHECKPOINT_SILVER = f"{CHECKPOINTS}/silver_orders_clean"
# "v2" : nouveau checkpoint apres le changement de watermark. Gold relit alors tout Silver et le
# MERGE corrige les fenetres deja ecrites, sans perdre l'historique de la table Delta.
CHECKPOINT_GOLD = f"{CHECKPOINTS}/gold_kpi_city_10min_v2"
KAFKA = {"kafka.bootstrap.servers": "kafka:9092", "subscribe": "orders"}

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
SCHEMA_SILVER = StructType(
    [c for c in SCHEMA if c.name != "city"] + [
        StructField("restaurant_name", StringType()),
        StructField("category",        StringType()),
        StructField("distance_band",   StringType()),
        StructField("kafka_partition", IntegerType()),
        StructField("kafka_offset",    LongType()),
        StructField("arrivee",         TimestampType()),
        StructField("traite_le",       TimestampType()),
        StructField("city",            StringType()),      # colonnes de partition (noms de dossiers)
        StructField("date",            DateType()),
    ])


def creer_session(nom):
    spark = (
        SparkSession.builder
        .master("spark://spark-master:7077")
        .appName(f"Partie5-{nom}")
        .config("spark.executor.memory", "1g")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ---------------------------------------------------------------- Kafka
def lire_kafka(spark):
    return (spark.readStream.format("kafka").options(**KAFKA)
            .option("startingOffsets", "earliest")       # seulement au tout premier lancement
            .option("maxOffsetsPerTrigger", 5000)
            .load())


def lire_kafka_batch(spark, fin="latest"):
    return (spark.read.format("kafka").options(**KAFKA)
            .option("startingOffsets", "earliest").option("endingOffsets", fin).load())


def typer(kafka):
    return (
        kafka
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("c"),
                F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("arrivee"))
        .select("c.*", "kafka_partition", "kafka_offset", "arrivee")
        .filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull())
    )


# ---------------------------------------------------------------- Bronze
def requete_bronze(spark, trigger):
    """Meme requete et meme checkpoint que dans la partie 4 : elle continue la ou elle s'est arretee.
    Bronze garde tout, y compris les doublons et les retards que Silver ignore."""
    return (
        lire_kafka(spark)
        .select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                "topic", "partition", "offset", "timestamp")
        .coalesce(1)
        .writeStream.queryName("bronze")
        .format("json").option("path", BRONZE)
        .option("checkpointLocation", f"{CHECKPOINTS}/partie4/bronze_orders_raw")
        .outputMode("append").trigger(processingTime=trigger).start()
    )


# ---------------------------------------------------------------- Etapes 1, 2, 3 : Silver
def requete_silver(spark, trigger):
    restaurants = (spark.read.schema("restaurant_id string, name string, category string")
                   .json(RESTAURANTS)
                   .select("restaurant_id", F.col("name").alias("restaurant_name"), "category"))
    bande = (F.when(F.col("distance_km") < 2, "court")
              .when(F.col("distance_km") <= 5, "moyen")
              .when(F.col("distance_km") > 5, "long"))
    propre = (
        typer(lire_kafka(spark))
        # 1. Dedoublonnage. dropDuplicates(["order_id", "status"]) garderait toutes les cles en
        #    memoire pour toujours, car event_time n'en fait pas partie. Cette variante de
        #    Spark 3.5 a les memes cles, mais les oublie quand le watermark est passe.
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["order_id", "status"])
        # 2. Enrichissement : jointure stream-static
        .join(F.broadcast(restaurants), on="restaurant_id", how="left")
        .withColumn("distance_band", bande)
        .withColumn("date", F.to_date("event_time"))
        .withColumn("traite_le", F.current_timestamp())
        .select([c.name for c in SCHEMA_SILVER])
    )
    # 3. Parquet, un dossier par ville puis par date
    return (
        propre.repartition("city")                       # un fichier par ville et par micro-batch
        .writeStream.queryName("silver")
        .format("parquet").option("path", SILVER)
        .option("checkpointLocation", CHECKPOINT_SILVER)
        .partitionBy("city", "date")
        .outputMode("append").trigger(processingTime=trigger).start()
    )


def lire_silver(spark):
    """Silver lue comme un flux : le nettoyage est fait une seule fois pour tous les calculs.

    Silver a deja ecarte les retards de plus de 10 min. Ici le watermark ne sert qu'a liberer la
    memoire. Il doit etre plus large : entre deux lots de Silver, une requete en attente fait avancer
    son watermark, et avec 10 min elle refusait quelques retards que Silver venait d'accepter."""
    return (spark.readStream.schema(SCHEMA_SILVER).parquet(SILVER)
            .withWatermark("event_time", "20 minutes"))


# ---------------------------------------------------------------- Etapes 4a et 5 : Gold
def ecrire_gold(lot, numero):
    """MERGE : met a jour les fenetres deja connues, ajoute les nouvelles.
    On ecrit des totaux, pas des increments : rejouer un micro-batch donne le meme resultat."""
    from delta.tables import DeltaTable
    lot = lot.persist()
    if not lot.isEmpty():
        spark = lot.sparkSession
        if not DeltaTable.isDeltaTable(spark, GOLD):
            lot.limit(0).write.format("delta").save(GOLD)     # cree la table vide
        (DeltaTable.forPath(spark, GOLD).alias("ancien")
         .merge(lot.alias("nouveau"),
                "ancien.city = nouveau.city AND ancien.debut = nouveau.debut")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
    lot.unpersist()


def nb(statut):
    return F.sum((F.col("status") == statut).cast("long"))


def requete_gold(spark, trigger):
    kpi = (
        lire_silver(spark)
        .groupBy(F.window("event_time", "10 minutes").alias("f"), "city")       # tumbling
        .agg(nb("CREATED").alias("commandes"),
             nb("DELIVERED").alias("livraisons"),
             F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0.0)), 2)
              .alias("ca_mad"))
        .select("city", F.col("f.start").alias("debut"), F.col("f.end").alias("fin"),
                "commandes", "livraisons", "ca_mad")
    )
    return (kpi.writeStream.queryName("gold").foreachBatch(ecrire_gold)
            .option("checkpointLocation", CHECKPOINT_GOLD)
            .outputMode("update").trigger(processingTime=trigger).start())


# ---------------------------------------------------------------- Etape 4b et 4c : autres fenetres
def requete_glissante(spark, trigger):
    taux = (
        lire_silver(spark)
        .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("f"), "city")   # sliding
        .agg(nb("CANCELLED").alias("annulees"), nb("DELIVERED").alias("livrees"))
        .select(F.date_format("f.start", "HH:mm").alias("de"), F.date_format("f.end", "HH:mm").alias("a"),
                F.col("f.start").alias("debut"), "city", "annulees", "livrees",
                F.round(100 * F.col("annulees") / (F.col("annulees") + F.col("livrees")), 1)
                 .alias("taux_annulation_pct"))
    )

    def afficher(lot, numero):
        print(f"\n=== TAUX D'ANNULATION, fenetre de 10 min toutes les 5 min (batch {numero}) ===", flush=True)
        lot.orderBy(F.desc("debut"), "city").drop("debut").show(24, truncate=False)

    return (taux.writeStream.queryName("glissante").foreachBatch(afficher)
            .option("checkpointLocation", f"{CHECKPOINTS}/fenetre_glissante_v2")
            .outputMode("update").trigger(processingTime=trigger).start())


def requete_sessions(spark, trigger):
    sessions = (
        lire_silver(spark)
        .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id")   # session
        .agg(F.count("*").alias("evenements"), F.max("event_time").alias("dernier"))
        .select("courier_id", F.col("s.start").alias("debut"), "dernier", "evenements",
                # la fenetre se termine 5 min apres le dernier evenement : on mesure le travail reel
                F.round((F.col("dernier").cast("long") - F.col("s.start").cast("long")) / 60, 1)
                 .alias("duree_min"))
    )

    def afficher(lot, numero):
        lot = lot.persist()
        print(f"\n=== SESSIONS DES LIVREURS, inactivite de 5 min (batch {numero}, {lot.count()} sessions) ===",
              flush=True)
        lot.orderBy(F.desc("duree_min"), "courier_id").show(12, truncate=False)
        lot.unpersist()

    # Spark refuse le mode update pour les sessions. complete montre aussi les sessions en cours ;
    # en production on prendrait append, qui n'ecrit que les sessions terminees et libere la memoire.
    return (sessions.writeStream.queryName("sessions").foreachBatch(afficher)
            .option("checkpointLocation", f"{CHECKPOINTS}/sessions_livreurs_v2")
            .outputMode("complete").trigger(processingTime=trigger).start())


# ---------------------------------------------------------------- Suivi et arret propre
def suivre(requetes, minutes):
    vus, fin = {}, time.time() + minutes * 60 if minutes else None
    while fin is None or time.time() < fin:
        for q in requetes:
            if q.exception():
                raise q.exception()
            p = q.lastProgress
            if not p or vus.get(q.name) == p["batchId"] or p["numInputRows"] == 0:
                continue
            vus[q.name] = p["batchId"]
            ligne = (f"{time.strftime('%H:%M:%S')} {q.name:<10} batch {p['batchId']:<4}"
                     f"{p['numInputRows']:>6} lignes lues  {p['durationMs'].get('triggerExecution', 0) / 1000:>5.1f} s")
            if q.name == "silver":
                etat = p["stateOperators"][0]
                ligne += (f"  | doublons retires {etat['customMetrics'].get('numDroppedDuplicateRows', 0)}"
                          f"  | trop en retard {etat['numRowsDroppedByWatermark']}"
                          f"  | cles en memoire {etat['numRowsTotal']}")
            print(ligne, flush=True)
        time.sleep(1)


def arreter(requetes):
    """Les requetes branchees sur Kafka finissent leur micro-batch et s'arretent.
    Les autres traitent ensuite tout ce que Silver a ecrit."""
    print("\nArret propre en cours (jusqu'a 2 minutes, ne pas refaire Ctrl+C)...", flush=True)
    for q in [q for q in requetes if q.name in ("silver", "bronze")]:
        limite = time.time() + 60
        while q.isActive and q.status["isTriggerActive"] and time.time() < limite:
            time.sleep(0.2)
        q.stop()
    for q in requetes:
        if q.isActive:
            q.processAllAvailable()
            q.stop()
    print("Pipeline arrete.", flush=True)


def attendre_silver(silver):
    """Les requetes suivantes lisent Silver : il faut qu'un premier micro-batch soit ecrit."""
    print("Demarrage de Silver...", flush=True)
    while not silver.lastProgress:
        if silver.exception():
            raise silver.exception()
        time.sleep(1)


# ---------------------------------------------------------------- Etape 6 : verification
def offsets_checkpoint(spark):
    """Lit checkpoints/silver_orders_clean : dernier micro-batch valide et ses offsets de fin."""
    sc = spark.sparkContext
    numeros = [int(c.rsplit("/", 1)[1]) for c, _ in sc.wholeTextFiles(f"{CHECKPOINT_SILVER}/commits").collect()
               if c.rsplit("/", 1)[1].isdigit()]
    dernier = max(numeros)
    contenu = sc.wholeTextFiles(f"{CHECKPOINT_SILVER}/offsets/{dernier}").collect()[0][1]
    return dernier, json.loads(contenu.strip().split("\n")[-1])


def verifier(spark):
    batch, offsets = offsets_checkpoint(spark)
    print(f"\n--- 1. Offsets : checkpoint (micro-batch {batch}) et fin du topic Kafka ---")
    fin_kafka = {str(l["partition"]): l["fin"] for l in
                 lire_kafka_batch(spark).groupBy("partition").agg((F.max("offset") + 1).alias("fin")).collect()}
    print(f"{'partition':<11}{'checkpoint':>12}{'fin Kafka':>12}{'retard (lag)':>14}")
    for p, o in sorted(offsets["orders"].items()):
        print(f"{p:<11}{o:>12}{fin_kafka.get(p, 0):>12}{fin_kafka.get(p, 0) - o:>14}")

    kafka = typer(lire_kafka_batch(spark, json.dumps(offsets))).cache()
    silver = spark.read.schema(SCHEMA_SILVER).parquet(SILVER).cache()
    cles = ["order_id", "status"]
    lus, uniques = kafka.count(), kafka.select(cles).distinct().count()
    ecrits, ecrits_uniques = silver.count(), silver.select(cles).distinct().count()
    # Une cle absente est justifiee si toutes ses copies avaient plus de 10 min de retard
    absents = (kafka.groupBy(cles)
               .agg(F.min((F.col("arrivee").cast("double") - F.col("event_time").cast("double")) / 60).alias("retard"))
               .join(silver.select(cles).distinct(), on=cles, how="left_anti").cache())
    # Le watermark suit le dernier event_time lu, pas l'horloge, et les 3 partitions n'avancent pas
    # exactement ensemble : la limite reelle est donc de 10 min a quelques secondes pres. On prend 9 min.
    trop_tard = absents.filter("retard >= 9").count()
    plus_petit = absents.agg(F.round(F.min("retard"), 1)).first()[0]
    pertes = absents.count() - trop_tard

    print("\n--- 2. Comptage ---")
    print(f"Messages Kafka lus jusqu'au checkpoint      : {lus}")
    print(f"  - doublons envoyes par le producteur      : {lus - uniques}")
    print(f"  - ignores par le watermark (retards)      : {trop_tard}  (plus petit retard ignore : {plus_petit} min)")
    print(f"  = lignes attendues dans Silver            : {uniques - trop_tard}")
    print(f"Lignes presentes dans Silver                : {ecrits}")
    print(f"Doublons dans Silver                        : {ecrits - ecrits_uniques}")
    print(f"Pertes non expliquees                       : {pertes}")
    print("RESULTAT :", "OK, ni perte ni doublon" if pertes == 0 and ecrits == ecrits_uniques else "ECART A ANALYSER")

    # Hors rattrapage du premier lancement : on ne garde que les 3 dernieres minutes traitees
    recent = silver.crossJoin(silver.agg(F.max("traite_le").alias("m"))).filter("traite_le >= m - INTERVAL 3 MINUTES")
    l = recent.select(F.percentile_approx(F.col("traite_le").cast("double") - F.col("arrivee").cast("double"),
                                          [0.5, 0.95]).alias("q")).first()["q"]
    print(f"\n--- 3. Attente dans Kafka (3 dernieres minutes) : mediane {l[0]:.1f} s, 95e centile {l[1]:.1f} s ---")


# ---------------------------------------------------------------- Etape 5 : lecture de Gold
def lire_gold(spark):
    gold = spark.read.format("delta").load(GOLD)
    print(f"\n--- Table Gold : {gold.count()} lignes (fenetre x ville) ---")
    gold.orderBy(F.desc("debut"), F.desc("ca_mad")).show(16, truncate=False)

    ca_gold = gold.agg(F.round(F.sum("ca_mad"), 2)).first()[0]
    ca_silver = (spark.read.schema(SCHEMA_SILVER).parquet(SILVER).filter("status = 'DELIVERED'")
                 .agg(F.round(F.sum("amount_mad"), 2)).first()[0])
    print(f"CA total Gold : {ca_gold:,.2f} MAD | CA total Silver : {ca_silver:,.2f} MAD")
    if abs(ca_gold - ca_silver) > 1:
        print("ECART : si 'fenetres' a tourne depuis, relance 'pipeline' pour que Gold rattrape Silver.")
    else:
        print("RESULTAT : OK, Gold et Silver sont identiques")

    print("\n--- DESCRIBE HISTORY ---")
    (spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`")
     .select("version", F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").alias("date"), "operation",
             F.col("operationMetrics")["numTargetRowsInserted"].alias("inserees"),
             F.col("operationMetrics")["numTargetRowsUpdated"].alias("mises_a_jour"))
     .show(15, truncate=False))


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("action", choices=["pipeline", "fenetres", "verifier", "gold"])
    a.add_argument("--trigger", default="30 seconds")
    a.add_argument("--minutes", type=float, default=0, help="arret automatique (0 = Ctrl+C)")
    args = a.parse_args()

    spark = creer_session(args.action)
    if args.action in ("verifier", "gold"):
        {"verifier": verifier, "gold": lire_gold}[args.action](spark)
        spark.stop()
    else:
        requetes = [requete_silver(spark, args.trigger)]
        try:
            attendre_silver(requetes[0])
            suite = [requete_gold, requete_bronze] if args.action == "pipeline" else [requete_glissante, requete_sessions]
            requetes += [r(spark, args.trigger) for r in suite]
            print("Pipeline lance. Spark UI : http://127.0.0.1:4040/StreamingQuery/", flush=True)
            suivre(requetes, args.minutes)
        except KeyboardInterrupt:
            pass
        finally:
            arreter(requetes)
            spark.stop()
