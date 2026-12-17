#!/bin/bash
# Kafka (KRaft mode, no ZooKeeper) and a brand new topic `transactions`.
source "$(dirname "$0")/config.sh"

TOPICS="$KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server $BROKER"
[ -x "$KAFKA_HOME/bin/kafka-topics.sh" ] || fail "Kafka introuvable dans $KAFKA_HOME (lance scripts/install.sh)"

if port_is_open 9092; then
    echo "Kafka tourne déjà."
else
    config="$KAFKA_HOME/config/server.properties"
    [ -f "$KAFKA_HOME/config/kraft/server.properties" ] && config="$KAFKA_HOME/config/kraft/server.properties"
    data_dir=$(grep -E '^log\.dirs' "$config" | cut -d= -f2)

    # first start: the data folder must be formatted
    if [ ! -f "$data_dir/meta.properties" ]; then
        id=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid | tail -1)
        "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$id" -c "$config" >"$LOGS/kafka-format.log" 2>&1 \
            || "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$id" -c "$config" >>"$LOGS/kafka-format.log" 2>&1 \
            || fail "formatage de Kafka impossible (voir logs/kafka-format.log)"
    fi

    nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$config" >"$LOGS/kafka.log" 2>&1 &
    wait_for "port_is_open 9092" 90 || fail "Kafka ne démarre pas (voir logs/kafka.log)"
fi

# start from an empty topic: Kafka keeps everything, and replaying twice would distort the counts
$TOPICS --delete --topic transactions >/dev/null 2>&1
wait_for "! $TOPICS --list | grep -qx transactions" 40 || fail "le topic transactions ne se supprime pas"
$TOPICS --create --topic transactions --partitions 3 --replication-factor 1 || fail "création du topic impossible"
