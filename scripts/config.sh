# Réglages communs. On peut les changer sans toucher au reste :
#   KAFKA_HOME=/opt/kafka FLINK_HOME=~/flink ./scripts/tout_lancer.sh

RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOGS="$RACINE/logs"
mkdir -p "$LOGS"

KAFKA_VERSION="${KAFKA_VERSION:-4.0.0}"
FLINK_VERSION="${FLINK_VERSION:-2.3.0}"
DEBEZIUM_VERSION="${DEBEZIUM_VERSION:-3.5.2.Final}"

KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka_2.13-$KAFKA_VERSION}"
FLINK_HOME="${FLINK_HOME:-$HOME/flink-$FLINK_VERSION}"

SEUIL="${SEUIL:-0.5}"
KAFKA="localhost:9092"

# psql en tant que postgres, depuis un dossier que cet utilisateur peut lire
sql() { (cd /tmp && sudo -u postgres psql "$@"); }

# attendre "commande" 60  : relance la commande toutes les 2 s jusqu'à ce qu'elle réussisse
attendre() {
    local essais=$(( ${2:-60} / 2 ))
    for _ in $(seq "$essais"); do
        eval "$1" >/dev/null 2>&1 && return 0
        sleep 2
    done
    return 1
}

port_ouvert() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

echec() { echo "ERREUR : $*" >&2; exit 1; }
