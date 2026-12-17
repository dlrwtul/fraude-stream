#!/bin/bash
# CapyMOA (Python) : les mêmes modèles que MOA, écrits en Python.
source "$(dirname "$0")/config.sh"

[ -d "$ROOT/venv-capymoa" ] || fail "venv-capymoa absent (lance scripts/install.sh)"
cd "$ROOT/ml"
nohup "$ROOT/venv-capymoa/bin/python" capymoa_online.py --threshold "$THRESHOLD" >"$LOGS/capymoa.log" 2>&1 &
echo "CapyMOA lancé (logs/capymoa.log)"
