"""Lab 4 — contrôles en batch : ce que le flux aurait dû produire, et ce qu'il a produit.

Usage, depuis la racine du dépôt : bash lab4/flux.sh spark controle.py MODE [ARGS]
  reference              sessions exactes de la journée, calculées en batch (sans watermark) -> lab4/donnees/reference
  sessions NOM           compare la sortie du flux lab4/donnees/NOM à la référence
  doublons NOM REF [N]   compare la sortie NOM à la sortie REF (sans panne) ; N : numéro d'un micro-batch à compter
  scores NOM             note les sessions en batch avec le modèle du Lab 1, puis compare aux scores du flux lab4/donnees/NOM
"""
import sys

from pyspark.sql import Window, functions as F

from commun import FIN, K, chemin, lire_topic, nombre, session

MODE = sys.argv[1]
spark = session("lab4-controle-" + MODE)
CLE = ["user_id", "debut", "fin", "n", "n_cart", "n_purchase"]
ABANDON = "n_cart > 0 AND n_purchase = 0"


def journee():
    """Tous les événements du topic, lus en batch, sans l'événement de fin."""
    return lire_topic(spark, flux=False).where(F.col("user_session") != FIN)


if MODE == "reference":
    ev = journee().cache()
    w = Window.partitionBy("user_id").orderBy("event_time")
    t = F.col("event_time").cast("long")
    s = (ev.withColumn("nouvelle", F.coalesce((t - F.lag(t).over(w) >= 1800).cast("int"), F.lit(1)))   # 1 800 s = 30 min
           .withColumn("num", F.sum("nouvelle").over(w.rowsBetween(Window.unboundedPreceding, 0)))
           .groupBy("user_id", "num")
           .agg(F.min("event_time").alias("debut"), F.max("event_time").alias("dernier"), F.count("*").alias("n"),
                F.sum((F.col("event_type") == "cart").cast("int")).alias("n_cart"),
                F.sum((F.col("event_type") == "purchase").cast("int")).alias("n_purchase"))
           .withColumn("fin", (F.col("dernier").cast("long") + 1800).cast("timestamp")).select(*CLE))
    s.write.mode("overwrite").parquet(chemin("reference"))
    s = spark.read.parquet(chemin("reference"))
    print(f"Batch : {nombre(ev.count())} événements, {nombre(s.count())} sessions (gap de 30 minutes), "
          f"dont {nombre(s.where(ABANDON).count())} paniers abandonnés.")
    print(f"Sessions avec au moins un cart : {nombre(s.where('n_cart > 0').count())} ; "
          f"avec au moins un purchase : {nombre(s.where('n_purchase > 0').count())}.")

if MODE == "sessions":
    ref = spark.read.parquet(chemin("reference")).select(*CLE)
    out = spark.read.parquet(chemin(sys.argv[2])).select(*CLE)
    total = journee().count()
    sortis = out.agg(F.sum("n")).first()[0]
    print(f"Flux  : {nombre(out.count())} sessions, {nombre(out.where(ABANDON).count())} paniers abandonnés, "
          f"{nombre(sortis)} événements comptés.")
    print(f"Batch : {nombre(ref.count())} sessions, {nombre(ref.where(ABANDON).count())} paniers abandonnés, "
          f"{nombre(total)} événements comptés.")
    print(f"Événements lus par le flux et comptés dans aucune session : {nombre(total - sortis)}.")
    print(f"Sessions identiques des deux côtés : {nombre(out.intersectAll(ref).count())} ; "
          f"propres au flux : {nombre(out.exceptAll(ref).count())} ; propres au batch : {nombre(ref.exceptAll(out).count())}.")

if MODE == "doublons":
    nom, nom_ref = sys.argv[2], sys.argv[3]
    brut = spark.read.parquet(chemin(nom))
    a, b = brut.select(*CLE), spark.read.parquet(chemin(nom_ref)).select(*CLE)
    print(f"{nom} : {nombre(a.count())} lignes, {nombre(a.distinct().count())} lignes distinctes ; "
          f"{nom_ref} (sans panne) : {nombre(b.count())} lignes.")
    print(f"Lignes en double dans {nom} : {nombre(a.count() - a.distinct().count())} ; "
          f"lignes de {nom_ref} absentes de {nom} : {nombre(b.exceptAll(a).count())} ; "
          f"lignes de {nom} en trop : {nombre(a.exceptAll(b).count())}.")
    if len(sys.argv) > 4 and "batch_id" in brut.columns:
        print(f"Lignes écrites par le micro-batch {sys.argv[4]} dans {nom} : {nombre(brut.where(F.col('batch_id') == int(sys.argv[4])).count())}.")

if MODE == "scores":
    from pyspark.ml import PipelineModel
    modele = PipelineModel.load("file:///lab4/secours/lab1_modele")
    proba = F.udf(lambda v: float(v[1]), "double")
    # Variables du Lab 1, calculées en batch sur les K premiers événements de chaque session
    ordre = F.when(F.col("event_type") == "view", 0).when(F.col("event_type") == "cart", 1).otherwise(2)
    rang = Window.partitionBy("user_session").orderBy("event_time", ordre, "product_id")
    e = journee().withColumn("rang", F.row_number().over(rang))
    p, ts = F.col("rang") <= K, F.col("event_time").cast("long")
    x = (e.groupBy("user_session").agg(
            F.count("*").alias("n_total"),
            F.max(F.when(p & (F.col("event_type") == "purchase"), 1).otherwise(0)).alias("achat_prefixe"),
            F.sum(F.when(p & (F.col("event_type") == "view"), 1).otherwise(0)).alias("n_vues"),
            F.sum(F.when(p & (F.col("event_type") == "cart"), 1).otherwise(0)).alias("n_paniers"),
            F.countDistinct(F.when(p, F.col("product_id"))).alias("n_produits"),
            F.countDistinct(F.when(p, F.col("category_id"))).alias("n_categories"),
            F.avg(F.when(p, F.col("price"))).alias("prix_moyen"),
            F.max(F.when(p, F.col("price"))).alias("prix_max"),
            (F.max(F.when(p, ts)) - F.min(ts)).alias("duree_s"),
            F.hour(F.min("event_time")).alias("heure_debut"))
         .where(f"n_total >= {K} AND achat_prefixe = 0"))
    modele.transform(x).select("user_session", proba("probability").alias("p_batch")).write.mode("overwrite").parquet(chemin("scores_batch"))
    g = spark.read.parquet(chemin("scores_batch"))
    s = spark.read.parquet(chemin(sys.argv[2]))
    w = Window.partitionBy("user_session")
    s1 = s.withColumn("premier", F.min("batch_id").over(w)).withColumn("dernier", F.max("batch_id").over(w))
    prem = s1.where("batch_id = premier").select("user_session", F.col("p_achat").alias("p_premier"), F.col("n_total").alias("n_premier"))
    dern = s1.where("batch_id = dernier").select("user_session", F.col("p_achat").alias("p_dernier"))
    j = g.join(prem, "user_session", "full").join(dern, "user_session", "full").cache()
    n_flux = prem.count()
    print(f"Batch : {nombre(g.count())} sessions notées. Flux : {nombre(n_flux)} sessions notées, {nombre(s.count())} lignes écrites "
          f"({s.count() / n_flux:.2f} lignes par session).")
    print(f"Sessions notées des deux côtés : {nombre(j.where('p_batch IS NOT NULL AND p_premier IS NOT NULL').count())} ; "
          f"par le flux seul : {nombre(j.where('p_batch IS NULL').count())} ; par le batch seul : {nombre(j.where('p_premier IS NULL').count())}.")
    print(f"Premier score du flux égal au score batch : {nombre(j.where('abs(p_batch - p_premier) < 1e-9').count())} sessions ; "
          f"dernier score égal : {nombre(j.where('abs(p_batch - p_dernier) < 1e-9').count())} sessions.")
    print(f"Sessions notées par le flux dès leur {K}e événement : {nombre(prem.where(f'n_premier = {K}').count())} ; "
          f"écart maximal entre premier score et score batch : {j.agg(F.max(F.abs(F.col('p_batch') - F.col('p_premier')))).first()[0]:.3f}.")
spark.stop()
