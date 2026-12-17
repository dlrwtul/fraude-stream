#!/bin/bash
# PostgreSQL : la base `fraude` avec les seuils et les règles Esper.
source "$(dirname "$0")/config.sh"

sudo systemctl start postgresql || echec "PostgreSQL ne démarre pas"

# Debezium lit le journal de PostgreSQL, qui doit donc être en mode « logical »
if [ "$(sql -Atc 'SHOW wal_level')" != "logical" ]; then
    sql -c "ALTER SYSTEM SET wal_level = 'logical';" >/dev/null
    sudo systemctl restart postgresql
fi

sql -c "ALTER USER postgres PASSWORD 'postgres';" >/dev/null
sql -Atc "SELECT 1 FROM pg_database WHERE datname = 'fraude'" | grep -q 1 \
    || sql -c "CREATE DATABASE fraude;" >/dev/null

sql -d fraude -q < "$RACINE/sql/init.sql" || echec "sql/init.sql a échoué"
sql -d fraude -c "SELECT rule_id, rule_name, active FROM regles_epl ORDER BY rule_id;"
