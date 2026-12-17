#!/bin/bash
# Envoie les transactions dans Kafka (environ 2 minutes).
source "$(dirname "$0")/config.sh"

[ -f "$RACINE/data/transactions.csv" ] || echec "pas de données (lance scripts/04_donnees.sh)"
"$RACINE/venv/bin/python" "$RACINE/kafka/producer.py" || echec "le producteur a échoué"

TOTAL=$("$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server $KAFKA --topic transactions | awk -F: '{s+=$3} END {print s}')
LIGNES=$(( $(wc -l < "$RACINE/data/transactions.csv") - 1 ))
echo "Kafka contient $TOTAL messages pour $LIGNES lignes dans le CSV"
