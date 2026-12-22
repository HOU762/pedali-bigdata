"""
Éléments partagés par les notebooks du Jalon 2 : session Spark, schémas, règle trip_band,
démarrage et arrêt du producteur Kafka, mesures de streaming.
"""
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
LAKE = os.environ.get("PEDALI_LAKE", "s3a://lake")
WORKSPACE = os.environ.get("PEDALI_WORKSPACE", "/workspace")
KAFKA = os.environ.get("PEDALI_KAFKA", "kafka:9092")
TOPIC = "trips"

# Mêmes schémas qu'en Partie 3
trips_schema = StructType([
    StructField("trip_id",       StringType(),    False),
    StructField("user_id",       StringType(),    True),
    StructField("vehicle_id",    StringType(),    True),
    StructField("vehicle_type",  StringType(),    True),
    StructField("start_station", StringType(),    True),
    StructField("end_station",   StringType(),    True),
    StructField("city",          StringType(),    True),
    StructField("status",        StringType(),    True),
    StructField("duration_s",    IntegerType(),   True),
    StructField("distance_km",   DoubleType(),    True),
    StructField("battery_pct",   IntegerType(),   True),
    StructField("price_mad",     DoubleType(),    True),
    StructField("event_time",    TimestampType(), True),
])

stations_schema = StructType([
    StructField("station_id", StringType(),  False),
    StructField("name",       StringType(),  True),
    StructField("city",       StringType(),  True),
    StructField("district",   StringType(),  True),
    StructField("zone_type",  StringType(),  True),
    StructField("capacity",   IntegerType(), True),
    StructField("latitude",   DoubleType(),  True),
    StructField("longitude",  DoubleType(),  True),
])


def trip_band_native(col):
    """court (< 10 min), moyen (10 à 30 min), long (> 30 min) ; version native de la Partie 3."""
    return (F.when(col.isNull(), None)
             .when(col < 600, "court")
             .when(col <= 1800, "moyen")
             .otherwise("long"))


def creer_session(app_name, **conf):
    """SparkSession connectée au Master, prête quand les 4 cœurs du cluster sont enregistrés."""
    b = (SparkSession.builder.appName(app_name).master(SPARK_MASTER)
         .config("spark.driver.host", os.environ.get("PEDALI_DRIVER_HOST", "jupyter"))
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.ui.showConsoleProgress", "false")   # ne pas mélanger barres de progression et sink console
         .config("spark.sql.shuffle.partitions", "4"))      # 1 par cœur : chaque partition a son state store
    for cle, valeur in conf.items():
        b = b.config(cle, valeur)
    spark = b.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    for _ in range(60):
        if sc.defaultParallelism >= 4:
            break
        time.sleep(1)
    else:
        print("ATTENTION : moins de 4 cœurs disponibles (autre notebook ouvert ? Worker arrêté ?)")
    print(f"Spark {spark.version} | master {sc.master} | cœurs {sc.defaultParallelism} | Spark UI : http://localhost:4040")
    return spark


# --------------------------------------------------------------------------- #
# Producteur Kafka (producer.py --mode kafka) lancé en arrière-plan
# --------------------------------------------------------------------------- #
JOURNAL_PRODUCTEUR = Path(WORKSPACE) / "data" / "producer.log"


def _producteurs_actifs():
    pids = []
    for p in Path("/proc").glob("[0-9]*"):
        try:
            args = (p / "cmdline").read_bytes().split(b"\0")
            etat = (p / "stat").read_text().rsplit(")", 1)[1].split()[0]
        except OSError:
            continue
        if etat != "Z" and b"kafka" in args and any(a.endswith(b"producer.py") for a in args):
            pids.append(int(p.name))
    return pids


def arreter_producteur():
    """Arrête proprement tout producteur lancé dans ce conteneur (Ctrl+C : il vide son tampon)."""
    pids = _producteurs_actifs()
    if not pids:
        print("Aucun producteur en cours.")
        return
    for pid in pids:
        os.kill(pid, signal.SIGINT)
    for _ in range(40):
        if not _producteurs_actifs():
            break
        time.sleep(0.5)
    fin = [l for l in JOURNAL_PRODUCTEUR.read_text().splitlines() if "publiés" in l]
    print("Producteur arrêté :", fin[-1] if fin else "(voir data/producer.log)")


def demarrer_producteur(rate=20, speed=1):
    """Lance `producer.py --mode kafka --rate <rate>` en arrière-plan (journal : data/producer.log).

    speed > 1 accélère l'horloge simulée (event_time) sans changer le débit réel."""
    if _producteurs_actifs():
        arreter_producteur()
    with open(JOURNAL_PRODUCTEUR, "w") as log:
        proc = subprocess.Popen(
            [sys.executable, "-u", f"{WORKSPACE}/producer/producer.py", "--mode", "kafka",
             "--rate", str(rate), "--speed", str(speed), "--bootstrap", KAFKA, "--topic", TOPIC],
            stdout=log, stderr=subprocess.STDOUT,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.default_int_handler))
    for _ in range(120):
        texte = JOURNAL_PRODUCTEUR.read_text()
        if "Publication sur" in texte:
            print(texte.strip())
            return
        if proc.poll() is not None:
            raise RuntimeError(f"Le producteur s'est arrêté :\n{texte}")
        time.sleep(0.5)
    raise RuntimeError(f"Le producteur ne démarre pas :\n{JOURNAL_PRODUCTEUR.read_text()}")


# --------------------------------------------------------------------------- #
# Suivi des requêtes de streaming
# --------------------------------------------------------------------------- #
def lots(query):
    """Progression de chaque micro-batch exécuté, dans l'ordre (sans les rapports d'inactivité)."""
    par_id = {}
    for p in query.recentProgress:
        garde = par_id.get(p["batchId"])
        if garde is None or p["numInputRows"] > garde["numInputRows"]:
            par_id[p["batchId"]] = p
    return [par_id[i] for i in sorted(par_id)]


def mesures(query):
    """Débit et durée de chaque micro-batch non vide."""
    return pd.DataFrame([{
        "batch": p["batchId"],
        "événements": p["numInputRows"],
        "entrée (évén./s)": p.get("inputRowsPerSecond") or 0.0,
        "traitement (évén./s)": p.get("processedRowsPerSecond") or 0.0,
        "durée (s)": p["durationMs"].get("triggerExecution", 0) / 1000,
    } for p in lots(query) if p["numInputRows"] > 0])


def arreter_requete(query, delai=60):
    """Arrête une requête entre deux micro-batches (stop() interrompt sinon le batch en cours,
    et Spark journalise « Data source write support ... is aborting »), puis fait remonter son erreur éventuelle."""
    fin = time.time() + delai
    while query.isActive and query.status["isTriggerActive"] and time.time() < fin:
        time.sleep(0.05)
    query.stop()
    verifier_erreur(query)


def verifier_erreur(query):
    if query.exception() is not None:
        raise query.exception()
