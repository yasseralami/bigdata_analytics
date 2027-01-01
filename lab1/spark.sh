#!/usr/bin/env bash
# Lab 1 : lance un script PySpark du dossier lab1/ dans le conteneur Spark 3.2.4 du cours (local[*], tous les cœurs).
# Usage, depuis la racine du dépôt : bash lab1/spark.sh prefixe.py
# La racine du dépôt est montée sur /depot dans le conteneur ; les sorties vont dans lab1/donnees/.
# Le premier lancement télécharge l'image et installe numpy dans un environnement Python du conteneur (MLlib en a besoin).
# DRIVER_MEM : mémoire du driver, 6g par défaut (Codespace de 16 Go) ; sur une machine plus petite : DRIVER_MEM=3g bash lab1/spark.sh …
set -euo pipefail
IMAGE="yassern1/hadoop-spark-jupyter:1.0.3"
LAB="$(cd "$(dirname "$0")" && pwd)"
DEPOT="$(dirname "$LAB")"
MEM="${DRIVER_MEM:-6g}"
script="$1"; shift
mkdir -p "$LAB/donnees"
set +e
docker run --rm -e TZ=UTC -v "$DEPOT":/depot --entrypoint bash "$IMAGE" -c "
  set -e
  V=/depot/lab1/donnees/.venv38
  if ! \$V/bin/python -c 'import numpy' 2>/dev/null; then
    python3 -m venv \$V
    \$V/bin/pip install -q --upgrade 'pip<25.1'
    \$V/bin/pip install -q 'numpy==1.24.4'
  fi
  cd /depot/lab1
  code=0
  PYSPARK_PYTHON=\$V/bin/python PYSPARK_DRIVER_PYTHON=\$V/bin/python \
  /usr/local/spark/bin/spark-submit --master 'local[*]' --driver-memory $MEM \
    --conf spark.ui.enabled=false --conf spark.sql.session.timeZone=UTC \
    /depot/lab1/$script $* || code=\$?
  chmod -R a+rwX /depot/lab1/donnees
  exit \$code
" 2>&1 | grep -v -E '^\s*$|WARN|INFO |^\[Stage|^\s+at |^Caused by|illegal reflective|Illegal reflective|log4j|FutureWarning'
exit "${PIPESTATUS[0]}"
