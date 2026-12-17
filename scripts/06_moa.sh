#!/bin/bash
# MOA (Java) : lit le topic Kafka et apprend en ligne. Tourne en arrière-plan, sortie dans logs/moa.log.
source "$(dirname "$0")/config.sh"

[ -d "$ROOT/venv-capymoa" ] || fail "venv-capymoa absent (lance scripts/install.sh)"

# le jar de MOA est fourni avec le paquet CapyMOA
moa_jar=$(cd / && "$ROOT/venv-capymoa/bin/python" -c "import capymoa,os; print(os.path.join(os.path.dirname(capymoa.__file__), 'jar', 'moa.jar'))" | tail -1)
[ -f "$moa_jar" ] || fail "moa.jar introuvable ($moa_jar)"

mkdir -p "$ROOT/ml/classes"
javac -encoding UTF-8 -cp "$moa_jar" -d "$ROOT/ml/classes" "$ROOT/ml/MoaOnline.java" || fail "MoaOnline ne compile pas"

# kafka-console-consumer lit le topic et passe chaque message à MoaOnline
# (il s'arrête après 90 s sans nouveau message)
nohup bash -c "'$KAFKA_HOME/bin/kafka-console-consumer.sh' --bootstrap-server $BROKER --topic transactions \
    --from-beginning --timeout-ms 90000 2>/dev/null \
    | java -Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8 -cp '$ROOT/ml/classes:$moa_jar' MoaOnline $THRESHOLD" \
    >"$LOGS/moa.log" 2>&1 &
echo "MOA lancé (logs/moa.log)"
