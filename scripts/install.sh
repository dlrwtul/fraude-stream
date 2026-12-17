#!/bin/bash
# Installs what is missing. Anything already installed is left alone.
source "$(dirname "$0")/config.sh"

echo "== Paquets système =="
missing=""
command -v java >/dev/null || missing="$missing openjdk-17-jdk"
command -v mvn >/dev/null  || missing="$missing maven"
command -v psql >/dev/null || missing="$missing postgresql"
command -v curl >/dev/null || missing="$missing curl"
python3 -m venv --help >/dev/null 2>&1 || missing="$missing python3-venv"

if [ -n "$missing" ]; then
    echo "Installation de :$missing"
    sudo apt update && sudo apt install -y $missing || fail "apt a échoué"
fi

echo "== Kafka $KAFKA_VERSION =="
if [ ! -x "$KAFKA_HOME/bin/kafka-topics.sh" ]; then
    cd "$HOME"
    curl -fLO "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/kafka_2.13-$KAFKA_VERSION.tgz" \
        || fail "téléchargement de Kafka impossible (vérifie KAFKA_VERSION)"
    tar -xzf "kafka_2.13-$KAFKA_VERSION.tgz"
fi

echo "== Flink $FLINK_VERSION =="
if [ ! -x "$FLINK_HOME/bin/flink" ]; then
    cd "$HOME"
    curl -fLO "https://archive.apache.org/dist/flink/flink-$FLINK_VERSION/flink-$FLINK_VERSION-bin-scala_2.12.tgz" \
        || fail "téléchargement de Flink impossible (vérifie FLINK_VERSION)"
    tar -xzf "flink-$FLINK_VERSION-bin-scala_2.12.tgz"
fi

echo "== Debezium $DEBEZIUM_VERSION =="
if ! ls "$ROOT/connect/plugins" 2>/dev/null | grep -qi debezium; then
    mkdir -p "$ROOT/connect/plugins"
    cd "$ROOT/connect"
    file="debezium-connector-postgres-$DEBEZIUM_VERSION-plugin.tar.gz"
    curl -fLO "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/$DEBEZIUM_VERSION/$file" \
        || fail "téléchargement de Debezium impossible (vérifie DEBEZIUM_VERSION)"
    tar -xzf "$file" -C plugins
    rm -f "$file"
fi

echo "== Python : producteur et River =="
cd "$ROOT"
[ -d venv ] || python3 -m venv venv
venv/bin/pip install -q -r requirements.txt || fail "pip a échoué (requirements.txt)"

echo "== Python : CapyMOA =="
[ -d venv-capymoa ] || python3 -m venv venv-capymoa
venv-capymoa/bin/pip install -q -r requirements-capymoa.txt || fail "pip a échoué (requirements-capymoa.txt)"

echo "Installation terminée."
