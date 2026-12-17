#!/bin/bash
# Compile le job Flink, démarre le cluster et lance le job.
source "$(dirname "$0")/config.sh"

[ -x "$FLINK_HOME/bin/flink" ] || echec "Flink introuvable dans $FLINK_HOME (lance scripts/00_installer.sh)"

# arrêt d'un ancien job ou cluster
"$FLINK_HOME/bin/flink" list 2>/dev/null | grep -oE '[0-9a-f]{32}' | xargs -r -n1 "$FLINK_HOME/bin/flink" cancel >/dev/null 2>&1
"$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1
rm -f "$FLINK_HOME"/log/*.out

# 3 lecteurs en parallèle : il faut au moins 3 emplacements (slots)
sed -i 's/numberOfTaskSlots: [0-9]*/numberOfTaskSlots: 4/' "$FLINK_HOME/conf/config.yaml"

(cd "$RACINE/flink-job" && mvn -q clean package -DskipTests) >"$LOGS/maven.log" 2>&1 \
    || { tail -30 "$LOGS/maven.log"; echec "la compilation a échoué (voir logs/maven.log)"; }

"$FLINK_HOME/bin/start-cluster.sh" >"$LOGS/flink-start.log" 2>&1
attendre "curl -sf http://localhost:8081/overview" 60 || echec "le cluster Flink ne répond pas"

"$FLINK_HOME/bin/flink" run -d -c fraude.FraudJob "$RACINE/flink-job/target/fraude-flink-1.0.jar" \
    || echec "le job n'a pas démarré"
echo "job lancé, interface sur http://localhost:8081"
