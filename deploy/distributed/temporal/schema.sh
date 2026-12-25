#!/bin/sh
# Creates or upgrades Temporal's tables. Runs before the Temporal servers, at every start.
set -eu
for pair in temporal:temporal temporal_visibility:visibility; do
    export SQL_DATABASE="${pair%%:*}"
    dir="/etc/temporal/schema/postgresql/v12/${pair#*:}/versioned"
    # the version table exists already on the second run; a real problem shows in the next step
    temporal-sql-tool -q setup-schema -v 0.0 >/tmp/setup.log 2>&1 || true
    temporal-sql-tool update-schema -d "$dir" || { cat /tmp/setup.log; exit 1; }
done
