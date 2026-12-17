#!/bin/bash
# Génère data/transactions.csv : 50 000 paiements normaux + 275 fraudes étiquetées.
source "$(dirname "$0")/config.sh"

cd "$ROOT"
python3 generator/generate.py || fail "la génération a échoué"
