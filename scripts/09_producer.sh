#!/bin/bash
# Envoie les transactions dans Kafka (environ 2 minutes).
source "$(dirname "$0")/config.sh"

[ -f "$ROOT/data/transactions.csv" ] || fail "pas de données (lance scripts/04_data.sh)"
"$ROOT/venv/bin/python" "$ROOT/kafka/producer.py" || fail "le producteur a échoué"

in_kafka=$("$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server $BROKER --topic transactions | awk -F: '{s+=$3} END {print s}')
in_csv=$(( $(wc -l < "$ROOT/data/transactions.csv") - 1 ))
echo "Kafka contient $in_kafka messages pour $in_csv lignes dans le CSV"
