#!/bin/bash
# MOA (Java) : lit le topic Kafka et apprend en ligne. Tourne en arrière-plan, sortie dans logs/moa.log.
source "$(dirname "$0")/config.sh"

[ -d "$RACINE/venv-capymoa" ] || echec "venv-capymoa absent (lance scripts/00_installer.sh)"
# le jar de MOA est fourni avec CapyMOA
MOA_JAR=$(cd / && "$RACINE/venv-capymoa/bin/python" -c "import capymoa,os; print(os.path.join(os.path.dirname(capymoa.__file__), 'jar', 'moa.jar'))" | tail -1)
[ -f "$MOA_JAR" ] || echec "moa.jar introuvable ($MOA_JAR)"

mkdir -p "$RACINE/ml/classes"
javac -cp "$MOA_JAR" -d "$RACINE/ml/classes" "$RACINE/ml/MoaEnLigne.java" || echec "MoaEnLigne ne compile pas"

# kafka-console-consumer lit le topic et passe chaque message à MoaEnLigne
# (il s'arrête après 90 s sans nouveau message)
nohup bash -c "'$KAFKA_HOME/bin/kafka-console-consumer.sh' --bootstrap-server $KAFKA --topic transactions \
    --from-beginning --timeout-ms 90000 2>/dev/null \
    | java -Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8 -cp '$RACINE/ml/classes:$MOA_JAR' MoaEnLigne $SEUIL" \
    >"$LOGS/moa.log" 2>&1 &
echo "MOA lancé (logs/moa.log)"
