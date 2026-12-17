#!/bin/bash
# Kafka Connect + Debezium : chaque changement dans PostgreSQL (thresholds, epl_rules) devient un message Kafka.
source "$(dirname "$0")/config.sh"

TOPICS="$KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server $BROKER"
ls "$ROOT/connect/plugins" 2>/dev/null | grep -qi debezium || fail "Debezium absent (lance scripts/install.sh)"

# on arrête un ancien Connect et on repart de zéro
pkill -f org.apache.kafka.connect.cli.ConnectStandalone 2>/dev/null
sleep 2
rm -f /tmp/connect-fraud.offsets
for topic in bank.public.thresholds bank.public.epl_rules; do
    $TOPICS --delete --topic "$topic" >/dev/null 2>&1
done
wait_for "! $TOPICS --list | grep -q '^bank.public'" 40
psql_admin -d fraud -Atc "SELECT pg_drop_replication_slot('fraud_slot') FROM pg_replication_slots WHERE slot_name = 'fraud_slot' AND NOT active" >/dev/null 2>&1
psql_admin -d fraud -c "DROP PUBLICATION IF EXISTS fraud_pub;" >/dev/null 2>&1

# Connect doit savoir où se trouve le plugin Debezium
cat > "$ROOT/connect/worker.properties" <<EOT
bootstrap.servers=$BROKER
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter.schemas.enable=false
offset.storage.file.filename=/tmp/connect-fraud.offsets
plugin.path=$ROOT/connect/plugins
EOT

nohup "$KAFKA_HOME/bin/connect-standalone.sh" "$ROOT/connect/worker.properties" >"$LOGS/connect.log" 2>&1 &
wait_for "curl -sf http://localhost:8083/" 120 || fail "Connect ne répond pas (voir logs/connect.log)"

# on crée le connecteur Debezium par l'API REST de Connect
code=$(curl -s -o "$LOGS/connect-post.log" -w '%{http_code}' -X POST \
    -H "Content-Type: application/json" --data @"$ROOT/connect/postgres.json" \
    http://localhost:8083/connectors)
if [ "$code" != "201" ]; then
    cat "$LOGS/connect-post.log"
    fail "le connecteur est refusé (code $code)"
fi

connector_state() {
    curl -s http://localhost:8083/connectors/fraud-cdc/status \
        | python3 -c "import sys,json; s=json.load(sys.stdin); print(s['connector']['state'], *[t['state'] for t in s['tasks']])"
}
wait_for '[ "$(connector_state)" = "RUNNING RUNNING" ]' 60 || fail "le connecteur ne tourne pas : $(connector_state)"
echo "Connecteur Debezium : RUNNING"
