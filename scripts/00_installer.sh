#!/bin/bash
# Installe ce qui manque. Ce qui est déjà là n'est pas touché.
source "$(dirname "$0")/config.sh"

echo "== paquets système =="
manquants=""
command -v java >/dev/null    || manquants="$manquants openjdk-17-jdk"
command -v mvn >/dev/null     || manquants="$manquants maven"
command -v psql >/dev/null    || manquants="$manquants postgresql"
command -v curl >/dev/null    || manquants="$manquants curl"
python3 -m venv --help >/dev/null 2>&1 || manquants="$manquants python3-venv"
if [ -n "$manquants" ]; then
    echo "installation de :$manquants"
    sudo apt update && sudo apt install -y $manquants || echec "apt a échoué"
fi

echo "== Kafka $KAFKA_VERSION =="
if [ ! -x "$KAFKA_HOME/bin/kafka-topics.sh" ]; then
    cd "$HOME" || exit 1
    curl -fLO "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/kafka_2.13-$KAFKA_VERSION.tgz" \
        || echec "téléchargement de Kafka impossible (vérifie KAFKA_VERSION)"
    tar -xzf "kafka_2.13-$KAFKA_VERSION.tgz"
fi

echo "== Flink $FLINK_VERSION =="
if [ ! -x "$FLINK_HOME/bin/flink" ]; then
    cd "$HOME" || exit 1
    curl -fLO "https://archive.apache.org/dist/flink/flink-$FLINK_VERSION/flink-$FLINK_VERSION-bin-scala_2.12.tgz" \
        || echec "téléchargement de Flink impossible (vérifie FLINK_VERSION)"
    tar -xzf "flink-$FLINK_VERSION-bin-scala_2.12.tgz"
fi

echo "== Debezium $DEBEZIUM_VERSION =="
if ! ls "$RACINE/connect/plugins" 2>/dev/null | grep -qi debezium; then
    mkdir -p "$RACINE/connect/plugins"
    cd "$RACINE/connect" || exit 1
    curl -fLO "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/$DEBEZIUM_VERSION/debezium-connector-postgres-$DEBEZIUM_VERSION-plugin.tar.gz" \
        || echec "téléchargement de Debezium impossible (vérifie DEBEZIUM_VERSION)"
    tar -xzf "debezium-connector-postgres-$DEBEZIUM_VERSION-plugin.tar.gz" -C plugins
    rm -f "debezium-connector-postgres-$DEBEZIUM_VERSION-plugin.tar.gz"
fi

echo "== Python : producteur et River =="
cd "$RACINE" || exit 1
[ -d venv ] || python3 -m venv venv
venv/bin/pip install -q -r requirements.txt || echec "pip (requirements.txt) a échoué"

echo "== Python : CapyMOA =="
[ -d venv-capymoa ] || python3 -m venv venv-capymoa
venv-capymoa/bin/pip install -q -r requirements-capymoa.txt || echec "pip (requirements-capymoa.txt) a échoué"

echo "installation terminée"
