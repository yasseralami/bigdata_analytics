"""Lab 4, section 1 : rejouer la journée du 2 octobre 2019 dans le topic Kafka rees46-j2.

Usage, depuis la racine du dépôt : bash lab4/flux.sh spark rejeu.py
Un message par événement : clé = user_id, valeur = l'événement en JSON.
Retards ajoutés, fixes (tirés d'un hachage de l'événement) : 1 événement sur 1 000 arrive 5 minutes après son event time,
1 sur 1 000 arrive 45 minutes après. Les messages sont écrits dans l'ordre d'arrivée, par une seule tâche.
Un événement de fin (3 octobre, 02:00, user_session « fin ») est écrit en dernier.
"""
import sys
import time

from pyspark.sql import functions as F

from commun import DONNEES, FIN, FORMAT_DATE, KAFKA, TOPIC, lire_topic, nombre, session

spark = session("lab4-rejeu")
def topic():
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", TOPIC).option("startingOffsets", "earliest").load())
if topic().count() > 0:
    print(f"Le topic {TOPIC} contient déjà des messages. Pour recommencer : bash lab4/flux.sh vider, puis relancez le rejeu.")
    spark.stop()
    sys.exit(0)

t = time.perf_counter()
ev = spark.read.parquet(f"{DONNEES}/jour2.parquet").withColumn("event_time", F.col("event_time").cast("timestamp"))
h = F.expr("pmod(xxhash64(user_session, product_id, event_time), 1000)")
ev = (ev.withColumn("retard_s", F.when(h == 7, 300).when(h == 8, 2700).otherwise(0))
        .withColumn("t_arrivee", (F.col("event_time").cast("long") + F.col("retard_s")).cast("timestamp")))
for r in ev.groupBy("retard_s").count().orderBy("retard_s").collect():
    print(f"retard de {r['retard_s'] // 60:>2} min : {nombre(r['count'])} événements", flush=True)

champs = ["event_time", "event_type", "product_id", "category_id", "category_code", "brand", "price",
          "user_id", "user_session", "retard_s"]
ordre = F.when(F.col("event_type") == "view", 0).when(F.col("event_type") == "cart", 1).otherwise(2)
def ecrire(df):
    (df.select(F.col("user_id").cast("string").alias("key"), F.to_json(F.struct(*champs), FORMAT_DATE).alias("value"))
       .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", TOPIC).save())
ecrire(ev.repartition(1).sortWithinPartitions("t_arrivee", ordre, "product_id"))   # une tâche, dans l'ordre d'arrivée
fin = spark.createDataFrame([("2019-10-03 02:00:00", "view", 0, 0, None, None, 0.0, 1, FIN, 0)],   # user_id 1
                            "event_time string, event_type string, product_id long, category_id long, category_code string, "
                            "brand string, price double, user_id long, user_session string, retard_s int")
ecrire(fin.withColumn("event_time", F.col("event_time").cast("timestamp")))
print(f"[coût] rejeu : {time.perf_counter() - t:.1f} s", flush=True)

lu = topic()
for r in lu.groupBy("partition").count().orderBy("partition").collect():
    print(f"partition {r['partition']} : {nombre(r['count'])} messages", flush=True)
print(f"total : {nombre(lu.count())} messages (la journée et l'événement de fin)")
print("Un message :", lu.selectExpr("CAST(key AS STRING) AS k", "CAST(value AS STRING) AS v").where("k <> '1'").first()["v"])
e = lire_topic(spark, flux=False).where(F.col("user_session") != FIN)
print("Sessions REES46 (user_session) :", nombre(e.select("user_session").distinct().count()),
      "; utilisateurs :", nombre(e.select("user_id").distinct().count()))
spark.stop()
