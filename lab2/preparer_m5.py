"""Lab 2 — télécharge M5 et prépare le magasin CA_1 (à lancer une fois).

Écrit dans lab2/donnees/ : ventes.parquet (toutes les séries, tous les niveaux), S.parquet (summing matrix),
tags.pkl (séries de chaque niveau), calendrier.parquet (événements et jours SNAP).
"""
import os
import pickle

import numpy as np
import pandas as pd
from datasetsforecast.m5 import M5
from hierarchicalforecast.utils import aggregate

from commun import DOSSIER, Chrono, a_plat, chemin

os.makedirs(DOSSIER, exist_ok=True)
SOURCE = os.path.join(DOSSIER, "m5", "datasets")

with Chrono("téléchargement de M5"):
    M5.download(DOSSIER)

with Chrono("préparation de CA_1"):
    large = pd.read_csv(os.path.join(SOURCE, "sales_train_validation.csv"))
    large = large[large.store_id == "CA_1"]
    cal = pd.read_csv(os.path.join(SOURCE, "calendar.csv"), parse_dates=["date"]).rename(columns={"date": "ds"})
    cal["d"] = "d_" + (np.arange(len(cal)) + 1).astype(str)

    # Une ligne par produit et par jour
    cles = ["store_id", "cat_id", "dept_id", "item_id"]
    jours = [c for c in large.columns if c.startswith("d_")]
    longue = large.melt(id_vars=cles, value_vars=jours, var_name="d", value_name="y")
    longue = longue.merge(cal[["d", "ds"]], on="d").drop(columns="d")
    longue["y"] = longue.y.astype("float32")

    # Les 4 niveaux : magasin, catégorie, département, produit
    ventes, S, tags = aggregate(longue, [cles[:1], cles[:2], cles[:3], cles])
    ventes = a_plat(ventes)
    ventes["y"] = ventes.y.astype("float32")

    # Covariates de calendrier, connues à l'avance
    calendrier = pd.DataFrame({
        "ds": cal.ds,
        "evenement": cal.event_name_1.notna().astype("int8"),
        "snap": cal.snap_CA.astype("int8"),
    })

    ventes.to_parquet(chemin("ventes.parquet"))
    S.to_parquet(chemin("S.parquet"))
    calendrier.to_parquet(chemin("calendrier.parquet"))
    with open(chemin("tags.pkl"), "wb") as f:
        pickle.dump(tags, f)

print(f"Séries : {ventes.unique_id.nunique()} ; lignes : {len(ventes)} ; "
      f"du {ventes.ds.min():%d/%m/%Y} au {ventes.ds.max():%d/%m/%Y}")
