#!/bin/bash
# Replica: при першому запуску копіює дані з primary (pg_basebackup) і стартує як hot standby.
set -e

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    until pg_basebackup -d "host=postgres port=5432 user=replicator password=replicator" \
            -D "$PGDATA" -R -X stream; do
        echo "waiting for primary..."
        rm -rf "${PGDATA:?}"/*
        sleep 1
    done
    chmod 0700 "$PGDATA"
fi

exec postgres -c hot_standby=on
