# Réglages communs à tous les scripts. On peut les changer depuis le terminal :
#   KAFKA_HOME=/opt/kafka FLINK_HOME=~/flink ./scripts/run_all.sh

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOGS="$ROOT/logs"
mkdir -p "$LOGS"

KAFKA_VERSION="${KAFKA_VERSION:-4.0.0}"
FLINK_VERSION="${FLINK_VERSION:-2.3.0}"
DEBEZIUM_VERSION="${DEBEZIUM_VERSION:-3.5.2.Final}"

KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka_2.13-$KAFKA_VERSION}"
FLINK_HOME="${FLINK_HOME:-$HOME/flink-$FLINK_VERSION}"

THRESHOLD="${THRESHOLD:-0.5}"     # score au-dessus duquel MOA et CapyMOA lèvent une alerte
BROKER="localhost:9092"

# lance psql en tant qu'utilisateur postgres
psql_admin() {
    (cd /tmp && sudo -u postgres psql "$@")
}

# wait_for "commande" 60 : relance la commande toutes les 2 secondes, abandonne après 60 secondes
wait_for() {
    local command="$1"
    local seconds="${2:-60}"
    local waited=0
    while [ "$waited" -lt "$seconds" ]; do
        if eval "$command" >/dev/null 2>&1; then
            return 0
        fi
        sleep 2
        waited=$((waited + 2))
    done
    return 1
}

port_is_open() {
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}

fail() {
    echo "ERREUR : $*" >&2
    exit 1
}
