#!/bin/bash
# PostgreSQL : la base `fraud` avec les tables `thresholds` et `epl_rules`.
source "$(dirname "$0")/config.sh"

sudo systemctl start postgresql || fail "PostgreSQL ne démarre pas"

# Debezium lit le journal de PostgreSQL, qui doit donc être en mode « logical »
if [ "$(psql_admin -Atc 'SHOW wal_level')" != "logical" ]; then
    psql_admin -c "ALTER SYSTEM SET wal_level = 'logical';" >/dev/null
    sudo systemctl restart postgresql
fi

psql_admin -c "ALTER USER postgres PASSWORD 'postgres';" >/dev/null

# on crée la base seulement si elle n'existe pas déjà
exists=$(psql_admin -Atc "SELECT 1 FROM pg_database WHERE datname = 'fraud'")
if [ -z "$exists" ]; then
    psql_admin -c "CREATE DATABASE fraud;" >/dev/null
fi

psql_admin -d fraud -q < "$ROOT/sql/init.sql" || fail "sql/init.sql a échoué"
psql_admin -d fraud -c "SELECT rule_id, rule_name, active FROM epl_rules ORDER BY rule_id;"
