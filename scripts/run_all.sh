#!/bin/bash
# Lance toute la chaîne, de PostgreSQL jusqu'aux modèles.
# Chaque étape est un script à part : on peut aussi les lancer une par une.
cd "$(dirname "$0")" || exit 1

./stop.sh

for step in 01_postgres 02_kafka 03_connect 04_data 05_flink 06_moa 07_capymoa 08_river; do
    echo
    echo "=== $step ==="
    ./$step.sh || exit 1
done

echo
echo "=== 09_producer ==="
./09_producer.sh || exit 1

echo
echo "On attend la fin des calculs (environ 2 minutes)..."
sleep 120
./10_results.sh
