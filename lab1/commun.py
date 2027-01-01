"""Lab 1 — éléments communs aux scripts DuckDB : chemins, connexion, mesure du temps."""
import os
import resource
import statistics
import time

import duckdb

LAB = os.path.dirname(os.path.abspath(__file__))
RACINE = os.path.dirname(LAB)
DONNEES = os.path.join(RACINE, "rees46-data")   # extraits de REES46, réutilisés par les Labs 3 et 4
SORTIES = os.path.join(LAB, "donnees")           # variables, modèle et scores produits par Spark
K = 3                                           # le modèle prédit au 3e événement de la session


def extrait(nom):
    """Extrait Parquet de REES46 : nom = j1, j2, j3 (1er, 2, 3 octobre), 7j ou mois."""
    return os.path.join(DONNEES, f"lab1_{nom}_tz.parquet")


MEMOIRE = os.environ.get("DUCKDB_MEM", "6GB")     # plafond de mémoire de DuckDB ; au-delà, il écrit sur le disque


def connexion():
    """Connexion DuckDB en mémoire, fuseau UTC, mémoire plafonnée (débordement dans lab1/donnees/.duckdb_tmp)."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET memory_limit = '{MEMOIRE}'")
    con.execute(f"SET temp_directory = '{os.path.join(SORTIES, '.duckdb_tmp')}'")
    return con


def mediane(calcul, fois=3):
    """Lance calcul() plusieurs fois ; renvoie son résultat et le temps médian, en secondes."""
    temps = []
    for _ in range(fois):
        t = time.perf_counter()
        resultat = calcul()
        temps.append(time.perf_counter() - t)
    return resultat, statistics.median(temps)


class Chrono:
    """with Chrono("étape") : affiche le temps écoulé et le pic de mémoire du processus."""

    def __init__(self, nom):
        self.nom = nom

    def __enter__(self):
        self.t = time.perf_counter()
        return self

    def __exit__(self, *exc):
        if exc[0] is None:
            pic = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 / 1024
            print(f"[coût] {self.nom} : {time.perf_counter() - self.t:.1f} s ; pic de mémoire {pic:.1f} Go", flush=True)
