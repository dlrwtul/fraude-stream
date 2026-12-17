#!/bin/bash
# Kafka Connect + Debezium : chaque changement dans PostgreSQL (seuils, regles_epl) devient un message Kafka.
source "$(dirname "$0")/config.sh"

KT="$KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server $KAFKA"
ls "$RACINE/connect/plugins" 2>/dev/null | grep -qi debezium || echec "Debezium absent (lance scripts/00_installer.sh)"

# on arrête un ancien Connect et on repart de zéro
pkill -f org.apache.kafka.connect.cli.ConnectStandalone 2>/dev/null
sleep 2
rm -f /tmp/connect-fraude.offsets
for t in bank.public.seuils bank.public.regles_epl; do $KT --delete --topic "$t" >/dev/null 2>&1; done
attendre "! $KT --list | grep -q '^bank.public'" 40
sql -d fraude -Atc "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'fraude_slot' AND NOT active" >/dev/null 2>&1
sql -d fraude -c "DROP PUBLICATION IF EXISTS fraude_pub;" >/dev/null 2>&1

cat > "$RACINE/connect/worker.properties" <<EOF
bootstrap.servers=$KAFKA
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter.schemas.enable=false
offset.storage.file.filename=/tmp/connect-fraude.offsets
plugin.path=$RACINE/connect/plugins
EOF

nohup "$KAFKA_HOME/bin/connect-standalone.sh" "$RACINE/connect/worker.properties" >"$LOGS/connect.log" 2>&1 &
attendre "curl -sf http://localhost:8083/" 120 || echec "Connect ne répond pas (voir logs/connect.log)"

CODE=$(curl -s -o "$LOGS/connect-post.log" -w '%{http_code}' -X POST \
    -H "Content-Type: application/json" --data @"$RACINE/connect/postgres.json" \
    http://localhost:8083/connectors)
[ "$CODE" = "201" ] || { cat "$LOGS/connect-post.log"; echec "le connecteur est refusé (code $CODE)"; }

etat() { curl -s http://localhost:8083/connectors/fraude-cdc/status | python3 -c "import sys,json; s=json.load(sys.stdin); print(s['connector']['state'], *[t['state'] for t in s['tasks']])"; }
attendre '[ "$(etat)" = "RUNNING RUNNING" ]' 60 || echec "le connecteur ne tourne pas : $(etat)"
echo "connecteur RUNNING"
