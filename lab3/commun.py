"""Lab 3 — éléments communs aux scripts : chemins, connexion DuckDB, mesure du temps et de la mémoire."""
import os
import resource
import time

import duckdb

DOSSIER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "donnees")
N = 10                 # longueur de la liste recommandée (top-N list)
COUPURE = "2019-10-07"  # train : avant cette date ; test : ce jour-là


def chemin(nom):
    return os.path.join(DOSSIER, nom)


def connexion():
    """Connexion DuckDB en mémoire, fuseau UTC."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    return con


def modeles():
    """Listes recommandées déjà calculées : {nom du modèle: fichier Parquet (user, rang, item)}."""
    fichiers = sorted(f for f in os.listdir(DOSSIER) if f.startswith("recs_") and f.endswith(".parquet"))
    return {f[5:-8]: chemin(f) for f in fichiers}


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


def journaux_du_test(rng, n, pi, delta, graine):
    """Section 7 : simule un test A/B (n utilisateurs par groupe en moyenne) et renvoie deux journaux du même test,
    X puis Y, sous la forme (n_a, n_b, x_a, x_b) : effectifs et nombres d'acheteurs des groupes A et B.
    Dans l'un des deux journaux, une partie des visites n'a pas été enregistrée."""
    import numpy as np
    groupe = rng.integers(0, 2, 2 * n)                               # 0 = A, 1 = B, tirage 50 / 50
    achat = rng.random(2 * n) < np.where(groupe == 1, pi + delta, pi)
    perdu = (groupe == 1) & ~achat & (rng.random(2 * n) < 0.04)
    gardes = [np.ones(2 * n, bool), ~perdu]
    if graine % 2:
        gardes.reverse()
    journaux = []
    for garde in gardes:
        g, a = groupe[garde], achat[garde]
        journaux.append((int((g == 0).sum()), int((g == 1).sum()), int(a[g == 0].sum()), int(a[g == 1].sum())))
    return journaux
