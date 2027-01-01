"""Lab 1 — préparer les extraits de REES46 (octobre 2019) dans rees46-data/.

  python lab1/preparer.py        partie 1 : 1er, 2 et 3 octobre, lus en flux depuis l'archive en ligne (sans la télécharger)
  python lab1/preparer.py mois   partie 2 : télécharge l'archive complète (1,7 Go), puis écrit les 7 premiers jours et le mois

Chaque extrait est un fichier Parquet ; event_time y est en TIMESTAMP WITH TIME ZONE (UTC).
Les données restent dans le Codespace : ne les ajoutez à aucun dépôt (rees46-data/ est dans .gitignore).
"""
import os
import subprocess
import sys

from commun import DONNEES, Chrono, connexion, extrait

URL = "https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz"
TAILLE = 1741928540                       # taille de l'archive, en octets
ARCHIVE = os.path.join(DONNEES, "2019-Oct.csv.gz")
COLONNES = "event_type, product_id, category_id, category_code, brand, price, user_id, user_session"
EXTRAITS = {                              # nom : (début inclus, fin exclue, nombre d'événements attendu)
    "j1": ("2019-10-01", "2019-10-02", 1244245),
    "j2": ("2019-10-02", "2019-10-03", 1191328),
    "j3": ("2019-10-03", "2019-10-04", 1127303),
    "7j": ("2019-10-01", "2019-10-08", 8829315),
    "mois": ("2019-10-01", "2019-11-01", 42448764),
}


def lire_csv(fichier):
    """Requête DuckDB qui lit un CSV de REES46 ; ts = horodatage UTC sans fuseau."""
    return (f"(SELECT strptime(event_time, '%Y-%m-%d %H:%M:%S UTC') AS ts, {COLONNES} "
            f"FROM read_csv('{fichier}', header = true, columns = {{'event_time': 'VARCHAR', 'event_type': 'VARCHAR', "
            "'product_id': 'BIGINT', 'category_id': 'BIGINT', 'category_code': 'VARCHAR', 'brand': 'VARCHAR', "
            "'price': 'DOUBLE', 'user_id': 'BIGINT', 'user_session': 'VARCHAR'}))")


def archive_complete():
    return os.path.exists(ARCHIVE) and os.path.getsize(ARCHIVE) == TAILLE


def telecharger():
    """Télécharge l'archive ; reprend là où un téléchargement interrompu s'est arrêté."""
    for essai in range(1, 21):
        if archive_complete():
            return
        print(f"Téléchargement de l'archive (1,7 Go), essai {essai}…", flush=True)
        subprocess.run(["curl", "-sS", "-L", "-C", "-", "-o", ARCHIVE, URL])
    sys.exit("Archive incomplète : relancez ce script, le téléchargement reprendra.")


def trois_premiers_jours():
    """Lit l'archive en flux et garde les lignes jusqu'au 3 octobre inclus (le fichier est trié par date)."""
    csv = os.path.join(DONNEES, "debut_oct.csv")
    flux = subprocess.Popen(f"curl -s -L '{URL}' 2>/dev/null | gzip -dc 2>/dev/null", shell=True, stdout=subprocess.PIPE, text=True)
    with open(csv, "w") as sortie:
        sortie.write(flux.stdout.readline())                  # en-tête
        for ligne in flux.stdout:
            if ligne[:10] >= "2019-10-04":
                break
            sortie.write(ligne)
    flux.stdout.close()                                    # arrête curl et gzip
    flux.kill()
    flux.wait()
    return csv


def ecrire(con, source, noms):
    for nom in noms:
        debut, fin, attendu = EXTRAITS[nom]
        if not os.path.exists(extrait(nom)):
            # Pas de tri : l'archive est dans l'ordre du temps, et DuckDB garde l'ordre de lecture.
            # Écriture dans un fichier temporaire, renommé à la fin : une interruption ne laisse pas d'extrait incomplet.
            with Chrono(f"extrait {nom}"):
                con.execute(f"""COPY (SELECT timezone('UTC', ts) AS event_time, {COLONNES} FROM {source}
                                     WHERE ts >= TIMESTAMP '{debut}' AND ts < TIMESTAMP '{fin}')
                               TO '{extrait(nom)}.tmp' (FORMAT parquet, COMPRESSION snappy)""")
                os.replace(extrait(nom) + ".tmp", extrait(nom))
        n, t0, t1 = con.execute(f"SELECT count(*), min(event_time), max(event_time) FROM '{extrait(nom)}'").fetchone()
        print(f"{nom} : {n} événements, du {t0} au {t1}")
        assert n == attendu, f"{nom} : {attendu} événements attendus ; supprimez le fichier et relancez"


os.makedirs(DONNEES, exist_ok=True)
con = connexion()
if sys.argv[1:] == ["mois"]:
    if not os.path.exists(extrait("mois")):
        telecharger()
    ecrire(con, lire_csv(ARCHIVE), ["mois"])
    # Les autres extraits sont découpés dans celui du mois, plus rapide à lire que l'archive
    ecrire(con, f"(SELECT timezone('UTC', event_time) AS ts, {COLONNES} FROM '{extrait('mois')}')", ["7j", "j1", "j2", "j3"])
else:
    if all(os.path.exists(extrait(n)) for n in ("j1", "j2", "j3")):
        source = None
    elif archive_complete():
        source = lire_csv(ARCHIVE)
    else:
        with Chrono("lecture en flux des 3 premiers jours"):
            csv = trois_premiers_jours()
        con.execute(f"CREATE TEMP TABLE debut AS SELECT * FROM {lire_csv(csv)}")
        os.remove(csv)
        source = "debut"
    ecrire(con, source, ["j1", "j2", "j3"])
print("Contrôle réussi")
