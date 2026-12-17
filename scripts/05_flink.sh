#!/bin/bash
# Builds the Flink job, starts the cluster and submits the job.
source "$(dirname "$0")/config.sh"

[ -x "$FLINK_HOME/bin/flink" ] || fail "Flink introuvable dans $FLINK_HOME (lance scripts/install.sh)"

# stop an old job and an old cluster
"$FLINK_HOME/bin/flink" list 2>/dev/null | grep -oE '[0-9a-f]{32}' | xargs -r -n1 "$FLINK_HOME/bin/flink" cancel >/dev/null 2>&1
"$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1
rm -f "$FLINK_HOME"/log/*.out

# the job reads with 3 workers in parallel, so it needs at least 3 slots
sed -i 's/numberOfTaskSlots: [0-9]*/numberOfTaskSlots: 4/' "$FLINK_HOME/conf/config.yaml"

(cd "$ROOT/flink-job" && mvn -q clean package -DskipTests) >"$LOGS/maven.log" 2>&1 \
    || { tail -30 "$LOGS/maven.log"; fail "la compilation a échoué (voir logs/maven.log)"; }

"$FLINK_HOME/bin/start-cluster.sh" >"$LOGS/flink-start.log" 2>&1
wait_for "curl -sf http://localhost:8081/overview" 60 || fail "le cluster Flink ne répond pas"

"$FLINK_HOME/bin/flink" run -d -c fraud.FraudJob "$ROOT/flink-job/target/fraud-flink-1.0.jar" \
    || fail "le job n'a pas démarré"
echo "Job lancé, interface sur http://localhost:8081"
