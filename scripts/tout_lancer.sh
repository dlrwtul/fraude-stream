#!/bin/bash
# Lance toute la chaîne, de PostgreSQL jusqu'aux modèles.
# Les étapes sont des scripts à part : on peut aussi les lancer une par une.
cd "$(dirname "$0")" || exit 1
source ./config.sh

./arreter.sh
for etape in 01_postgres 02_kafka 03_connect 04_donnees 05_flink 06_moa 07_capymoa 08_river; do
    echo
    echo "=== $etape ==="
    ./$etape.sh || exit 1
done

echo
echo "=== 09_producteur ==="
./09_producteur.sh || exit 1

echo
echo "On attend la fin des calculs (environ 2 minutes)..."
sleep 120
./10_resultats.sh
