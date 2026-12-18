#!/usr/bin/env bash
# Kafka local à un nœud (mode KRaft) pour le développement : start | stop | status.
# Décision d'architecture : docs/decisions/2026-12-18-streaming-kafka.md
set -euo pipefail

KAFKA_VERSION="4.4.0" # version installée par .devcontainer/Dockerfile
BROKER_ADDRESS="127.0.0.1:9092"
CONTROLLER_ADDRESS="127.0.0.1:9093"
TOPIC="wikimedia.recentchange"
TOPIC_PARTITIONS=1
TOPIC_RETENTION_MS=86400000 # 24 h
START_TIMEOUT_S=60
STOP_TIMEOUT_S=30

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Données, configuration et journaux du broker ; `data/` est ignoré par git.
DATA_DIR="${KAFKA_DATA_DIR:-$PROJECT_ROOT/data/kafka}"
CONFIG_FILE="$DATA_DIR/server.properties"
STORAGE_DIR="$DATA_DIR/storage"
PID_FILE="$DATA_DIR/kafka.pid"
export LOG_DIR="$DATA_DIR/logs" # lu par les scripts de Kafka
BROKER_OUT="$LOG_DIR/broker.out"

fail() {
  echo "Erreur : $*" >&2
  exit 1
}

# Vrai si le broker lancé par ce script tourne encore (le PID peut avoir été réattribué).
is_running() {
  local pid
  [[ -f "$PID_FILE" ]] || return 1
  pid="$(cat "$PID_FILE")"
  kill -0 "$pid" 2>/dev/null && grep -qa kafka "/proc/$pid/cmdline" 2>/dev/null
}

list_topics() {
  timeout 15 "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER_ADDRESS" --list 2>/dev/null
}

topic_exists() {
  list_topics | grep -qxF "$TOPIC"
}

write_config() {
  mkdir -p "$DATA_DIR" "$LOG_DIR"
  cat >"$CONFIG_FILE" <<EOF
# Généré par scripts/kafka.sh : un nœud, broker et controller combinés (KRaft).
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@$CONTROLLER_ADDRESS
listeners=PLAINTEXT://$BROKER_ADDRESS,CONTROLLER://$CONTROLLER_ADDRESS
advertised.listeners=PLAINTEXT://$BROKER_ADDRESS
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$STORAGE_DIR
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
# Le topic n'est créé que par ce script, avec sa rétention : jamais à la volée par un producteur.
auto.create.topics.enable=false
EOF
}

start() {
  [[ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]] ||
    fail "Kafka $KAFKA_VERSION introuvable dans $KAFKA_HOME : reconstruire le devcontainer (ou définir KAFKA_HOME)."

  if is_running; then
    echo "Kafka tourne déjà (PID $(cat "$PID_FILE")) sur $BROKER_ADDRESS."
  else
    write_config
    if [[ ! -f "$STORAGE_DIR/meta.properties" ]]; then
      echo "Premier lancement : formatage du stockage dans $STORAGE_DIR."
      "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$CONFIG_FILE" >/dev/null
    fi
    nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONFIG_FILE" >"$BROKER_OUT" 2>&1 &
    echo $! >"$PID_FILE"
    echo "Démarrage de Kafka (PID $!), attente de $BROKER_ADDRESS…"
  fi

  local deadline=$((SECONDS + START_TIMEOUT_S))
  until list_topics >/dev/null; do
    is_running || fail "le broker s'est arrêté pendant le démarrage ; voir $BROKER_OUT"
    ((SECONDS < deadline)) || fail "le broker ne répond pas sur $BROKER_ADDRESS après $START_TIMEOUT_S s ; voir $BROKER_OUT"
    sleep 0.2
  done

  if topic_exists; then
    echo "Topic $TOPIC déjà présent."
  else
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BROKER_ADDRESS" --create --topic "$TOPIC" \
      --partitions "$TOPIC_PARTITIONS" --replication-factor 1 --config "retention.ms=$TOPIC_RETENTION_MS" >/dev/null
    echo "Topic $TOPIC créé ($TOPIC_PARTITIONS partition, rétention $TOPIC_RETENTION_MS ms)."
  fi
  echo "Kafka prêt sur $BROKER_ADDRESS."
}

stop() {
  if ! is_running; then
    rm -f "$PID_FILE"
    echo "Kafka n'est pas démarré."
    return 0
  fi
  local pid deadline=$((SECONDS + STOP_TIMEOUT_S))
  pid="$(cat "$PID_FILE")"
  kill "$pid" # SIGTERM : arrêt propre du broker
  while kill -0 "$pid" 2>/dev/null; do
    ((SECONDS < deadline)) || fail "le broker (PID $pid) ne s'est pas arrêté après $STOP_TIMEOUT_S s"
    sleep 0.2
  done
  rm -f "$PID_FILE"
  echo "Kafka arrêté."
}

status() {
  if ! is_running; then
    echo "Kafka : arrêté."
    return 1
  fi
  echo "Kafka : démarré (PID $(cat "$PID_FILE")) sur $BROKER_ADDRESS."
  if topic_exists; then echo "Topic $TOPIC : présent."; else echo "Topic $TOPIC : absent."; fi
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  *) fail "usage : scripts/kafka.sh start|stop|status" ;;
esac
