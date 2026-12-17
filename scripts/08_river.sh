#!/bin/bash
# River (Python): the alternative to CapyMOA, without Java.
source "$(dirname "$0")/config.sh"

[ -d "$ROOT/venv" ] || fail "venv absent (lance scripts/install.sh)"
cd "$ROOT/ml"
nohup "$ROOT/venv/bin/python" river_online.py >"$LOGS/river.log" 2>&1 &
echo "River lancé (logs/river.log)"
