#!/bin/bash
# CapyMOA (Python) : les mêmes modèles que MOA, écrits en Python.
source "$(dirname "$0")/config.sh"

[ -d "$RACINE/venv-capymoa" ] || echec "venv-capymoa absent (lance scripts/00_installer.sh)"
cd "$RACINE/ml" || exit 1
nohup "$RACINE/venv-capymoa/bin/python" capymoa_en_ligne.py --seuil "$SEUIL" >"$LOGS/capymoa.log" 2>&1 &
echo "CapyMOA lancé (logs/capymoa.log)"
