"""Lab 2 — éléments communs aux scripts : chemins, niveaux, chargement, mesure du temps et de la mémoire."""
import os
import pickle
import resource
import time

import pandas as pd

DOSSIER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "donnees")
NIVEAUX = ["magasin", "catégorie", "département", "produit"]
H = 28         # horizon : 28 jours
FENETRES = 3   # rolling origin : 3 fenêtres


def chemin(nom):
    return os.path.join(DOSSIER, nom)


def charger():
    """ventes (unique_id, ds, y), summing matrix S, tags (séries par niveau), niveau (série -> niveau)."""
    ventes = pd.read_parquet(chemin("ventes.parquet"))
    S = pd.read_parquet(chemin("S.parquet"))
    with open(chemin("tags.pkl"), "rb") as f:
        tags = pickle.load(f)
    niveau = {serie: n for n, series in zip(NIVEAUX, tags.values()) for serie in series}
    return ventes, S, tags, niveau


def a_plat(df):
    """Remet unique_id en colonne si la bibliothèque l'a placé en index."""
    return df.reset_index(drop="unique_id" in df.columns)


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
