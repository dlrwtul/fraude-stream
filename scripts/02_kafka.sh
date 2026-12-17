#!/bin/bash
# Kafka (mode KRaft, sans ZooKeeper) et un topic `transactions` tout neuf.
source "$(dirname "$0")/config.sh"

KT="$KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server $KAFKA"
[ -x "$KAFKA_HOME/bin/kafka-topics.sh" ] || echec "Kafka introuvable dans $KAFKA_HOME (lance scripts/00_installer.sh)"

if port_ouvert 9092; then
    echo "Kafka tourne déjà"
else
    CONF="$KAFKA_HOME/config/server.properties"
    [ -f "$KAFKA_HOME/config/kraft/server.properties" ] && CONF="$KAFKA_HOME/config/kraft/server.properties"
    DONNEES=$(grep -E '^log\.dirs' "$CONF" | cut -d= -f2)

    # premier démarrage : il faut formater le dossier de données
    if [ ! -f "$DONNEES/meta.properties" ]; then
        ID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid | tail -1)
        "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$ID" -c "$CONF" >"$LOGS/kafka-format.log" 2>&1 \
            || "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$ID" -c "$CONF" >>"$LOGS/kafka-format.log" 2>&1 \
            || echec "formatage de Kafka impossible (voir logs/kafka-format.log)"
    fi

    nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONF" >"$LOGS/kafka.log" 2>&1 &
    attendre "port_ouvert 9092" 90 || echec "Kafka ne démarre pas (voir logs/kafka.log)"
fi

# on repart d'un topic vide : Kafka garde tout, et rejouer deux fois fausserait les comptes
$KT --delete --topic transactions >/dev/null 2>&1
attendre "! $KT --list | grep -qx transactions" 40 || echec "le topic transactions ne se supprime pas"
$KT --create --topic transactions --partitions 3 --replication-factor 1 || echec "création du topic impossible"
