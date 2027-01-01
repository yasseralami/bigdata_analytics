"""Lab 4, section 0 : extraire la journée du 2 octobre 2019 de l'archive REES46.

Usage, depuis la racine du dépôt : python lab4/preparer_jour.py [ARCHIVE]
Archive cherchée dans : l'argument, rees46-data/, lab3/donnees/, lab4/donnees/ ; sinon elle est téléchargée (1,7 Go).
Écrit lab4/donnees/jour2.parquet : event_time (UTC), event_type, product_id, category_id, category_code, brand, price, user_id, user_session.
Les données restent dans le Codespace : ne les ajoutez à aucun dépôt.
"""
import os
import subprocess
import sys
import time

import duckdb

URL = "https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz"
TAILLE = 1741928540   # taille de l'archive, en octets
ATTENDU = 1191328     # événements du 2 octobre 2019 qui portent un user_session
LAB = os.path.dirname(os.path.abspath(__file__))
RACINE = os.path.dirname(LAB)
DOSSIER = os.path.join(LAB, "donnees")
SORTIE = os.path.join(DOSSIER, "jour2.parquet")

os.makedirs(DOSSIER, exist_ok=True)
candidates = sys.argv[1:] + [os.path.join(RACINE, "rees46-data", "2019-Oct.csv.gz"),
                             os.path.join(RACINE, "lab3", "donnees", "2019-Oct.csv.gz"),
                             os.path.join(DOSSIER, "2019-Oct.csv.gz")]
archive = next((a for a in candidates if os.path.exists(a) and os.path.getsize(a) == TAILLE), None)
if archive is None:
    archive = candidates[-1]
    print("Téléchargement de l'archive (1,7 Go)…", flush=True)
    subprocess.run(["curl", "-sS", "-L", "-C", "-", "-o", archive, URL], check=True)
    if os.path.getsize(archive) != TAILLE:
        sys.exit("Archive incomplète : relancez ce script, le téléchargement reprendra.")
print("Source : archive", archive, flush=True)

t = time.perf_counter()
con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
con.execute(f"""
    COPY (SELECT strptime(event_time, '%Y-%m-%d %H:%M:%S UTC') AT TIME ZONE 'UTC' AS event_time,
                 event_type, product_id, category_id, category_code, brand, price, user_id, user_session
          FROM read_csv('{archive}', header = true, columns = {{'event_time': 'VARCHAR', 'event_type': 'VARCHAR',
                        'product_id': 'BIGINT', 'category_id': 'BIGINT', 'category_code': 'VARCHAR', 'brand': 'VARCHAR',
                        'price': 'DOUBLE', 'user_id': 'BIGINT', 'user_session': 'VARCHAR'}})
          WHERE event_time LIKE '2019-10-02 %' AND user_session IS NOT NULL
          ORDER BY event_time)
    TO '{SORTIE}' (FORMAT parquet)""")
n, debut, fin = con.execute(f"SELECT count(*), min(event_time), max(event_time) FROM '{SORTIE}'").fetchone()
types = con.execute(f"SELECT event_type, count(*) FROM '{SORTIE}' GROUP BY 1 ORDER BY 2 DESC").fetchall()
print(f"[coût] extraction : {time.perf_counter() - t:.1f} s", flush=True)
print(f"{n} événements, de {debut:%Y-%m-%d %H:%M:%S} à {fin:%H:%M:%S} (UTC) ; " + ", ".join(f"{k} {v}" for k, v in types))
if n != ATTENDU:
    sys.exit(f"Contrôle échoué : {ATTENDU} événements attendus.")
print("Contrôle réussi : lab4/donnees/jour2.parquet est prêt.")
