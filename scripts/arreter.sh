#!/bin/bash
# Arrête tout (PostgreSQL reste allumé, c'est un service système).
source "$(dirname "$0")/config.sh"

pkill -f capymoa_en_ligne.py
pkill -f river_en_ligne.py
pkill -f MoaEnLigne
"$FLINK_HOME/bin/flink" list 2>/dev/null | grep -oE '[0-9a-f]{32}' | xargs -r -n1 "$FLINK_HOME/bin/flink" cancel >/dev/null 2>&1
"$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1
pkill -f org.apache.kafka.connect.cli.ConnectStandalone
sleep 2
sql -d fraude -Atc "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'fraude_slot' AND NOT active" >/dev/null 2>&1
"$KAFKA_HOME/bin/kafka-server-stop.sh" >/dev/null 2>&1
echo "tout est arrêté"
