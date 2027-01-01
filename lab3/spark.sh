#!/usr/bin/env bash
# Lab 3 : lance un script PySpark du dossier lab3/ dans le conteneur Spark 3.2.4 du cours.
# Usage, depuis la racine du dépôt : bash lab3/spark.sh als.py 10 1
# Le premier lancement télécharge l'image et installe numpy dans un environnement Python du conteneur.
set -euo pipefail
IMAGE="yassern1/hadoop-spark-jupyter:1.0.3"
LAB="$(cd "$(dirname "$0")" && pwd)"
script="$1"; shift
docker run --rm -e TZ=UTC -v "$LAB":/lab3 --entrypoint bash "$IMAGE" -c "
  set -e
  V=/lab3/donnees/.venv38
  if ! \$V/bin/python -c 'import numpy' 2>/dev/null; then
    python3 -m venv \$V
    \$V/bin/pip install -q --upgrade 'pip<25.1'
    \$V/bin/pip install -q 'numpy==1.24.4'
  fi
  cd /lab3
  PYSPARK_PYTHON=\$V/bin/python PYSPARK_DRIVER_PYTHON=\$V/bin/python \
  /usr/local/spark/bin/spark-submit --master 'local[4]' --driver-memory 6g \
    --conf spark.ui.enabled=false --conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=8 \
    /lab3/$script $* ; code=\$?
  chmod -R a+rwX /lab3/donnees
  exit \$code
" 2>&1 | grep -v -E '^\s*$|WARN|INFO |^\[Stage|^\s+at |^Caused by|illegal reflective|Illegal reflective|log4j|FutureWarning' || true
