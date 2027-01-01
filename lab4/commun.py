"""Lab 4 — éléments communs aux scripts PySpark : session, lecture du topic, suivi d'une requête en flux, mesures."""
import time

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = "localhost:9092"
TOPIC = "rees46-j2"             # la journée du 2 octobre 2019, rejouée par rejeu.py
DONNEES = "file:///lab4/donnees"  # file:// : le disque du conteneur, et non HDFS
LOCAL = "/lab4/donnees"
GAP = "30 minutes"               # une session se ferme après 30 minutes sans événement
SEUIL = "10 minutes"             # seuil du watermark
PAR_BATCH = 20000                # événements lus par micro-batch, au plus
FIN = "fin"                      # user_session de l'événement de fin, ajouté par rejeu.py (3 octobre, 02:00)
K = 3                            # Lab 1 : une session est notée sur ses 3 premiers événements
FORMAT_DATE = {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss'Z'"}
SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("event_time", T.TimestampType()), ("event_type", T.StringType()), ("product_id", T.LongType()),
    ("category_id", T.LongType()), ("category_code", T.StringType()), ("brand", T.StringType()),
    ("price", T.DoubleType()), ("user_id", T.LongType()), ("user_session", T.StringType()), ("retard_s", T.IntegerType())]])


def session(nom, partitions=4):
    """SparkSession du lab : fuseau UTC, peu de partitions de shuffle (et donc de state)."""
    spark = (SparkSession.builder.appName(nom).config("spark.sql.shuffle.partitions", str(partitions))
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def chemin(nom):
    return f"{DONNEES}/{nom}"


def nombre(x):
    return f"{int(x):,}".replace(",", " ")


def lire_topic(spark, flux=True, topic=TOPIC):
    """Les événements du topic, une colonne par champ. flux=True : DataFrame en flux ; flux=False : lecture batch du topic entier."""
    lecteur = spark.readStream if flux else spark.read
    lecteur = (lecteur.format("kafka").option("kafka.bootstrap.servers", KAFKA)
               .option("subscribe", topic).option("startingOffsets", "earliest"))
    if flux:
        lecteur = lecteur.option("maxOffsetsPerTrigger", PAR_BATCH)
    return (lecteur.load().select(F.from_json(F.col("value").cast("string"), SCHEMA, FORMAT_DATE).alias("e"))
            .select("e.*"))


def suivre(q):
    """Attend que la requête ait lu tout le topic, l'arrête, et renvoie le compte rendu (progress) de chaque micro-batch."""
    vus, repos = {}, 0
    while q.isActive and repos < 3:
        time.sleep(2)
        for p in q.recentProgress:          # les 100 derniers comptes rendus
            if "addBatch" in p["durationMs"]:  # un micro-batch a été exécuté (avec ou sans données)
                vus[p["batchId"]] = p
        p = q.lastProgress
        repos = repos + 1 if (p is not None and p["numInputRows"] == 0 and not q.status["isDataAvailable"]) else 0
    if q.exception() is not None:
        print("La requête s'est arrêtée sur une erreur :", str(q.exception())[:400], flush=True)
    q.stop()
    return [vus[b] for b in sorted(vus)]


def cout(progres, pas=10):
    """Affiche latency (durée d'un micro-batch), throughput (lignes par seconde) et taille du state."""
    if not progres:
        print("[coût] aucun micro-batch exécuté : tout le topic avait déjà été traité (checkpoint).", flush=True)
        return
    def state(p):
        return sum(int(s["numRowsTotal"]) for s in p.get("stateOperators", []))
    def wm(p):
        w = p.get("eventTime", {}).get("watermark", "")
        return "aucun" if (not w or w.startswith("1970")) else w[:19]
    for p in progres:
        if p["batchId"] % pas == 0 or p is progres[-1]:
            print(f"  micro-batch {p['batchId']:>3} : {p['numInputRows']:>6} lignes lues ; "
                  f"{p['durationMs']['triggerExecution'] / 1000:5.2f} s ; watermark utilisé {wm(p)} ; state {nombre(state(p))} lignes", flush=True)
    pleins = [p for p in progres if p["numInputRows"] > 0]
    durees = [p["durationMs"]["triggerExecution"] / 1000 for p in pleins]
    debits = [p["processedRowsPerSecond"] for p in pleins]
    print(f"[coût] micro-batches {progres[0]['batchId']} à {progres[-1]['batchId']}, dont {len(progres) - len(pleins)} sans données ; "
          f"lignes lues : {nombre(sum(p['numInputRows'] for p in pleins))}", flush=True)
    print(f"[coût] latency : {sum(durees) / max(len(durees), 1):.2f} s par micro-batch en moyenne, {max(durees or [0]):.2f} s au maximum", flush=True)
    print(f"[coût] throughput : {nombre(sum(debits) / max(len(debits), 1))} lignes par seconde en moyenne", flush=True)
    print(f"[coût] state : {nombre(max(state(p) for p in progres))} lignes au maximum", flush=True)


if __name__ == "__main__":   # lancé par « flux.sh demarrer » : vérifie Spark et le connecteur Kafka
    spark = session("lab4-verification")
    n = spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC).load().count()
    print(f"Spark {spark.version}, {spark.sparkContext.master}, fuseau {spark.conf.get('spark.sql.session.timeZone')} ; "
          f"topic {TOPIC} : {nombre(n)} messages. Environnement prêt.", flush=True)
    spark.stop()
