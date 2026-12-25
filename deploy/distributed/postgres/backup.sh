#!/bin/bash
# Backups of the whole database server: bookings, event log and Temporal's trips, all from the
# same moment. Each one is checked before it counts.
#
#   run              one every BACKUP_HOURS; a restart doesn't make an extra one
#   now              one now
#   list
#   restore FILE --yes      while both copies of Postgres are stopped (docs/FAILOVER.md)
#
# They hold names and trips: treat them as personal data. They are on the same computer as the
# database here; copy them to another place for real use.
set -euo pipefail
export PATH="/usr/lib/postgresql/17/bin:$PATH" PGPASSWORD="${REPLICATION_PASSWORD:-}" PGCONNECT_TIMEOUT=5
B=/backups; KEEP=${BACKUP_KEEP:-7}

backup() {
    local name tmp; name="$(date -u +%Y%m%dT%H%M%SZ)"; tmp="$B/.making"
    rm -rf "$tmp"
    pg_basebackup -h postgres -U replicator -D "$tmp" -X stream -c fast
    pg_verifybackup -q "$tmp"
    tar -czf "$B/.$name.part" -C "$tmp" .
    rm -rf "$tmp"
    mv "$B/.$name.part" "$B/$name.tar.gz"
    ls -1 "$B"/*.tar.gz | head -n "-$KEEP" | xargs -r rm --
    echo "backup $name.tar.gz is complete and checked"
}

# recent MINUTES: is the newest backup younger?
recent() { [ -n "$(find "$B" -maxdepth 1 -name '*.tar.gz' -mmin "-$1" 2>/dev/null)" ]; }
MINUTES=$((${BACKUP_HOURS:-24} * 60))

case "${1:-run}" in
now) backup ;;
list) ls -1sh "$B" ;;
run)
    while :; do
        # as a program of its own: bash ignores errors inside a function that is followed by ||
        recent "$MINUTES" || bash "$0" now || echo "WARNING: the backup failed; next try in 5 minutes"
        sleep 300 &
        wait $!
    done ;;
healthy) recent "$((MINUTES + 60))" ;;
restore)
    file="$B/$(basename "${2:-none}")"
    [ -f "$file" ] || { echo "no such backup: ${2:-}. See: backup.sh list"; exit 1; }
    [ "${3:-}" = --yes ] || { echo "This puts everything back to that backup. Add --yes to do it."; exit 1; }
    for host in postgres-1 postgres-2; do
        if pg_isready -q -t 2 -h $host -p 5432 || pg_isready -q -t 2 -h $host -p 5433; then
            echo "$host is running. Stop everything first."; exit 1; fi
    done
    when="$(date -u +%Y%m%dT%H%M%SZ)"
    for data in /data-1 /data-2; do     # keep what was there: a restore can be a mistake too
        if [ -d "$data/pgdata" ]; then mv "$data/pgdata" "$data/before-$when"; fi
    done
    mkdir /data-1/pgdata
    tar -xzf "$file" -C /data-1/pgdata
    chown -R postgres:postgres /data-1/pgdata; chmod 700 /data-1/pgdata
    echo postgres-1 > /cluster/leader; echo off > /cluster/sync
    echo "Restored $(basename "$file"). The data from before is kept as before-$when." ;;
*) echo "unknown command: $1"; exit 1 ;;
esac
