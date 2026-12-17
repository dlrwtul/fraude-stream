#!/bin/bash
# Generates data/transactions.csv: 50,000 normal payments + 275 labelled frauds.
source "$(dirname "$0")/config.sh"

cd "$ROOT"
python3 generator/generate.py || fail "la génération a échoué"
