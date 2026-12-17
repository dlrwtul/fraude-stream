#!/bin/bash
# River (Python) : l'alternative à CapyMOA, sans Java.
source "$(dirname "$0")/config.sh"

[ -d "$RACINE/venv" ] || echec "venv absent (lance scripts/00_installer.sh)"
cd "$RACINE/ml" || exit 1
nohup "$RACINE/venv/bin/python" river_en_ligne.py >"$LOGS/river.log" 2>&1 &
echo "River lancé (logs/river.log)"
