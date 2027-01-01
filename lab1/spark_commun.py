"""Lab 1 — éléments communs aux scripts Spark (lancés par spark.sh, dans le conteneur Spark 3.2.4 du cours).

Dans le conteneur, la racine du dépôt est montée sur /depot : les chemins commencent par file:///depot
(sans ce préfixe, Spark chercherait les fichiers dans HDFS).
"""
import statistics
import time

from pyspark.sql import SparkSession

DONNEES = "file:///depot/rees46-data"
SORTIES = "file:///depot/lab1/donnees"
K = 3
# Les 8 variables du préfixe, dans l'ordre du modèle (le Lab 4 réutilise ce modèle)
VARS = ["n_vues", "n_paniers", "n_produits", "n_categories", "prix_moyen", "prix_max", "duree_s", "heure_debut"]
S1 = "c9cdc2c0-45c1-4902-b7f3-30b58b3d3f14"   # la session 1 du cours (1er octobre)


def extrait(nom):
    """Extrait Parquet de REES46 : nom = j1, j2, j3, 7j ou mois."""
    return f"{DONNEES}/lab1_{nom}_tz.parquet"


def session_spark(nom):
    spark = SparkSession.builder.appName(nom).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def mediane(calcul, fois=3):
    """Lance calcul() plusieurs fois ; renvoie son résultat et le temps médian, en secondes."""
    temps = []
    for _ in range(fois):
        t = time.perf_counter()
        resultat = calcul()
        temps.append(time.perf_counter() - t)
    return resultat, statistics.median(temps)


class Chrono:
    """with Chrono("étape") : affiche le temps écoulé."""

    def __init__(self, nom):
        self.nom = nom

    def __enter__(self):
        self.t = time.perf_counter()
        return self

    def __exit__(self, *exc):
        if exc[0] is None:
            print(f"[coût] {self.nom} : {time.perf_counter() - self.t:.1f} s", flush=True)
