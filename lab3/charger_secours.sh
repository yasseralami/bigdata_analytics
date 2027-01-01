#!/usr/bin/env bash
# Lab 3 : installe dans lab3/donnees/ une archive de secours remise par l'enseignant
# (listes de l'ALS si Spark ne démarre pas ; modèles ALS pour le Lab 5).
# Usage, depuis la racine du dépôt : bash lab3/charger_secours.sh chemin/vers/secours-lab3-listes.tar.gz
set -euo pipefail
LAB="$(cd "$(dirname "$0")" && pwd)"
archive="${1:?Usage : bash lab3/charger_secours.sh ARCHIVE.tar.gz}"
[ -f "$archive" ] || { echo "Archive introuvable : $archive"; exit 1; }
# Seuls les dossiers recs_als_* et modele_als_* sont acceptés
if tar -tzf "$archive" | grep -v -E '^(recs_als_[0-9]+_[0-9]+\.parquet|modele_als_[0-9]+_[0-9]+)(/|$)' | grep -q .; then
  echo "Archive refusée : elle contient autre chose que les listes ou les modèles de l'ALS."; exit 1
fi
mkdir -p "$LAB/donnees"
tar -xzf "$archive" -C "$LAB/donnees"
echo "Secours installé dans lab3/donnees/ :"
tar -tzf "$archive" | cut -d/ -f1 | sort -u | sed 's/^/  /'
