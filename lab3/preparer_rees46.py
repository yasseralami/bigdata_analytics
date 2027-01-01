"""Lab 3, section 0 : préparer REES46 (1er au 7 octobre 2019) pour la recommandation.

Source, par ordre de préférence : l'extrait de 7 jours du Lab 1, l'archive déjà téléchargée, sinon un téléchargement.
Écrit dans lab3/donnees/ :
  evenements.parquet       event_time, event_type, user, item (7 jours)
  interactions.parquet     train (1er au 6) : user, item, r (nombre d'événements), dernier (dernier événement)
  verite_achats.parquet    test (le 7) : couples (user, item) achetés
  verite_nouveaux.parquet  les mêmes, sans les couples déjà présents dans le train
  users_actifs.parquet     utilisateurs du train qui reviennent le 7 : on leur calcule une liste
Les données restent dans le Codespace : ne les ajoutez à aucun dépôt.
"""
import os
import subprocess
import sys

from commun import COUPURE, DOSSIER, Chrono, chemin, connexion

URL = "https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz"
TAILLE = 1741928540          # taille de l'archive, en octets
MIN_USERS, MIN_ITEMS = 5, 5  # produits vus par au moins 5 utilisateurs, utilisateurs ayant au moins 5 produits
RACINE = os.path.dirname(DOSSIER.rstrip("/").rsplit("/", 1)[0]) or "."

os.makedirs(DOSSIER, exist_ok=True)
con = connexion()

# 1. Les événements des 7 jours
lab1 = os.path.join(RACINE, "rees46-data", "lab1_7j_tz.parquet")
archives = [os.path.join(RACINE, "rees46-data", "2019-Oct.csv.gz"), chemin("2019-Oct.csv.gz")]
with Chrono("événements des 7 jours"):
    if os.path.exists(lab1):
        print("Source : extrait de 7 jours du Lab 1")
        source = f"(SELECT event_time AS ts, event_type, user_id, product_id FROM '{lab1}')"
    else:
        archive = next((a for a in archives if os.path.exists(a) and os.path.getsize(a) == TAILLE), None)
        if archive is None:
            archive = archives[-1]
            print("Téléchargement de l'archive (1,7 Go)…", flush=True)
            subprocess.run(["curl", "-sS", "-L", "-C", "-", "-o", archive, URL], check=True)
            if os.path.getsize(archive) != TAILLE:
                sys.exit("Archive incomplète : relancez ce script, le téléchargement reprendra.")
        print("Source : archive", archive)
        source = (f"(SELECT strptime(event_time, '%Y-%m-%d %H:%M:%S UTC') AT TIME ZONE 'UTC' AS ts, event_type, user_id, product_id "
                  f"FROM read_csv('{archive}', header = true, columns = {{'event_time': 'VARCHAR', 'event_type': 'VARCHAR', "
                  "'product_id': 'BIGINT', 'category_id': 'BIGINT', 'category_code': 'VARCHAR', 'brand': 'VARCHAR', "
                  "'price': 'DOUBLE', 'user_id': 'BIGINT', 'user_session': 'VARCHAR'}))")
    con.execute(f"""COPY (SELECT ts AS event_time, event_type, user_id::INTEGER AS "user", product_id::INTEGER AS item
                         FROM {source}
                         WHERE ts >= TIMESTAMPTZ '2019-10-01 00:00:00+00' AND ts < TIMESTAMPTZ '2019-10-08 00:00:00+00')
                   TO '{chemin("evenements.parquet")}' (FORMAT parquet)""")

# 2. Train : un couple (utilisateur, produit) par ligne, r = nombre d'événements
with Chrono("matrice d'interactions et vérités terrain"):
    con.execute(f"""
        CREATE TEMP TABLE brut AS
        SELECT "user", item, count(*)::FLOAT AS r, max(event_time) AS dernier
        FROM '{chemin("evenements.parquet")}' WHERE event_time < TIMESTAMPTZ '{COUPURE} 00:00:00+00' GROUP BY "user", item""")
    con.execute(f"""
        CREATE TEMP TABLE inter AS
        WITH produits AS (SELECT item FROM brut GROUP BY item HAVING count(*) >= {MIN_USERS}),
             b AS (SELECT * FROM brut WHERE item IN (SELECT item FROM produits)),
             clients AS (SELECT "user" FROM b GROUP BY "user" HAVING count(*) >= {MIN_ITEMS})
        SELECT * FROM b WHERE "user" IN (SELECT "user" FROM clients)""")
    con.execute(f"COPY (SELECT * FROM inter ORDER BY \"user\", item) TO '{chemin('interactions.parquet')}' (FORMAT parquet)")

    # 3. Test : ce que les utilisateurs du train ont fait le 7, sur les produits du train
    con.execute(f"""
        CREATE TEMP TABLE test AS
        SELECT DISTINCT e."user", e.item, e.event_type
        FROM '{chemin("evenements.parquet")}' e
        WHERE e.event_time >= TIMESTAMPTZ '{COUPURE} 00:00:00+00'
          AND e."user" IN (SELECT "user" FROM inter) AND e.item IN (SELECT item FROM inter)""")
    con.execute(f"""COPY (SELECT "user", item FROM test WHERE event_type = 'purchase' ORDER BY 1, 2)
                   TO '{chemin('verite_achats.parquet')}' (FORMAT parquet)""")
    con.execute(f"""COPY (SELECT t."user", t.item FROM test t ANTI JOIN inter i ON t."user" = i."user" AND t.item = i.item
                         WHERE t.event_type = 'purchase' ORDER BY 1, 2)
                   TO '{chemin('verite_nouveaux.parquet')}' (FORMAT parquet)""")
    con.execute(f"""COPY (SELECT DISTINCT "user" FROM test WHERE event_type IN ('view', 'purchase') ORDER BY 1)
                   TO '{chemin('users_actifs.parquet')}' (FORMAT parquet)""")

# 4. Contrôle
n_ev, debut, fin = con.execute(f"SELECT count(*), min(event_time), max(event_time) FROM '{chemin('evenements.parquet')}'").fetchone()
couples, users, items = con.execute('SELECT count(*), count(DISTINCT "user"), count(DISTINCT item) FROM inter').fetchone()
acheteurs = con.execute(f"SELECT count(DISTINCT \"user\") FROM '{chemin('verite_achats.parquet')}'").fetchone()[0]
nouveaux = con.execute(f"SELECT count(DISTINCT \"user\") FROM '{chemin('verite_nouveaux.parquet')}'").fetchone()[0]
actifs = con.execute(f"SELECT count(*) FROM '{chemin('users_actifs.parquet')}'").fetchone()[0]
print(f"Événements : {n_ev}, du {debut} au {fin}")
print(f"Train : {couples} couples, {users} utilisateurs, {items} produits")
print(f"Test : {actifs} utilisateurs actifs le 7, dont {acheteurs} acheteurs ; {nouveaux} ont acheté un produit jamais consulté")
assert (couples, users, items) == (3268846, 262638, 63664), "train inattendu : vérifiez la source des données"
print("Contrôle réussi")
