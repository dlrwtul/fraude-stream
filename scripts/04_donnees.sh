#!/bin/bash
# Génère data/transactions.csv : 50 000 paiements normaux + 275 fraudes étiquetées.
source "$(dirname "$0")/config.sh"

cd "$RACINE" || exit 1
python3 donnees/generer.py || echec "la génération a échoué"
