#!/usr/bin/env bash
# Lab 4 : le conteneur du lab (Spark 3.2.4, Kafka 3.5.1 et ZooKeeper, image du cours).
# Usage, depuis la racine du dépôt :
#   bash lab4/flux.sh demarrer                  lance le conteneur, ZooKeeper, Kafka, crée le topic rees46-j2
#   bash lab4/flux.sh spark SCRIPT.py [ARGS]    lance un script PySpark du dossier lab4/ (local[2], fuseau UTC, connecteur Kafka)
#   bash lab4/flux.sh topics [OPTIONS]          kafka-topics.sh sur le broker du lab (--list, --describe --topic …)
#   bash lab4/flux.sh vider                     supprime puis recrée le topic rees46-j2
#   bash lab4/flux.sh arreter                   arrête et supprime le conteneur (le topic est perdu, lab4/donnees/ reste)
set -euo pipefail
IMAGE="yassern1/hadoop-spark-jupyter:1.0.3"
NOM="lab4-flux"
TOPIC="rees46-j2"
PAQUET="org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4"
LAB="$(cd "$(dirname "$0")" && pwd)"
K=/usr/local/kafka
V=/lab4/donnees/.venv38
BRUIT='^\s*$|WARN|INFO |^\[Stage|^\s+at |^Caused by|llegal reflective|log4j|FutureWarning|^\s*::|^\s+found |^downloading |^\s+\[SUCCESSFUL|^Ivy Default|^The jars for|added as a dependency|^\s+confs: |^\s+-{20,}|^\s+\|.*\|\s*$|retrieving ::|artifacts copied|^\s+org\.apache\.spark#| in \[default\]$|ERROR|py4j|^\s+\.\.\. [0-9]+ more|^(p[0-9]+|call|ro[0-9]+|L[0-9]+|e)$'

actif() { docker ps --format '{{.Names}}' | grep -qx "$NOM"; }
pret()  { docker exec "$NOM" $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; }
soumettre() {  # soumettre SCRIPT.py [ARGS]
  local script="$1"; shift
  docker exec -e TZ=UTC -w /lab4 "$NOM" bash -c "
    PYSPARK_PYTHON=$V/bin/python PYSPARK_DRIVER_PYTHON=$V/bin/python \
    /usr/local/spark/bin/spark-submit --master 'local[2]' --driver-memory 4g --packages $PAQUET \
      --driver-java-options -Dfile.encoding=UTF-8 \
      --conf spark.ui.enabled=false --conf spark.sql.session.timeZone=UTC \
      /lab4/$script $* ; code=\$?
    chmod -R a+rwX /lab4/donnees 2>/dev/null
    exit \$code" 2>&1 | grep -v -E "$BRUIT" || true
}
creer_topic() {
  for i in $(seq 20); do
    docker exec "$NOM" $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
      --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "Le topic $TOPIC n'a pas pu être créé." ; exit 1
}

case "${1:-}" in
  demarrer)
    mkdir -p "$LAB/donnees"
    if ! actif; then
      docker rm -f "$NOM" >/dev/null 2>&1 || true
      docker run -d --init --name "$NOM" -e TZ=UTC -v "$LAB":/lab4 --entrypoint bash "$IMAGE" -c 'sleep infinity' >/dev/null
      echo "Conteneur $NOM lancé."
    fi
    if ! pret; then
      docker exec -d "$NOM" bash -c "$K/bin/zookeeper-server-start.sh $K/config/zookeeper.properties > /root/zk.log 2>&1"
      sleep 5
      docker exec -d "$NOM" bash -c "$K/bin/kafka-server-start.sh $K/config/server.properties > /root/kafka.log 2>&1"
      for i in $(seq 30); do pret && break; sleep 2; done
      pret || { echo "Kafka ne répond pas : relancez cette commande."; exit 1; }
    fi
    echo "ZooKeeper et Kafka démarrés."
    creer_topic
    docker exec "$NOM" bash -c "
      set -e
      if ! $V/bin/python -c 'import numpy' 2>/dev/null; then
        python3 -m venv $V
        $V/bin/pip install -q --upgrade 'pip<25.1'
        $V/bin/pip install -q 'numpy==1.24.4'
      fi
      chmod -R a+rwX /lab4/donnees"
    echo "Connecteur Kafka de Spark : téléchargement au premier lancement (environ une minute)…"
    soumettre commun.py
    ;;
  spark)
    shift
    [ $# -ge 1 ] || { echo "Usage : bash lab4/flux.sh spark SCRIPT.py [ARGS]"; exit 1; }
    actif || { echo "Le conteneur est arrêté : bash lab4/flux.sh demarrer"; exit 1; }
    soumettre "$@"
    ;;
  topics)
    shift
    docker exec "$NOM" $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"
    ;;
  vider)
    docker exec "$NOM" $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null 2>&1 || true
    creer_topic
    echo "Topic $TOPIC vide, 3 partitions."
    ;;
  arreter)
    docker rm -f "$NOM" >/dev/null 2>&1 || true
    echo "Conteneur $NOM arrêté et supprimé."
    ;;
  *)
    sed -n '2,8p' "$0"; exit 1
    ;;
esac
