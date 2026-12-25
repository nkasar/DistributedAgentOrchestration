#!/bin/bash
# Runs one of two copies of Postgres. One leads; the other follows and takes over if needed.
# See docs/FAILOVER.md. NODE and PEER are the names of this copy and the other one.
#
#   /cluster/leader  who leads. Only a change under the lock counts; it is the referee, so it
#                    must be one thing that both copies see. Here it is a shared volume; on
#                    several machines use etcd (Patroni) or a managed database.
#   /cluster/sync    "on" while every commit waits for the follower. Only then may it take over
#                    by itself: it is certain to have everything that was confirmed.
#
# The leader listens on 5432, the follower on 5433. Both answer to the name "postgres", so
# clients that try all addresses of a name always find the leader.
#
# With a second region (docs/REGIONS.md), /cluster/role says what this region's copies do:
#   main     as above
#   copy     the leading copy follows the other region (REMOTE), a little behind; the other one idles.
#            It never takes over by itself: only a person can know that the other region is lost
set -u
export PATH="/usr/lib/postgresql/17/bin:$PATH" PGCONNECT_TIMEOUT=2
C=/cluster; CONF=/etc/ha
PATIENCE=${PATIENCE:-10}        # seconds without the other copy before anything changes
# Other services that work without Postgres. Reaching one proves that my own network works. Without
# this, a follower that is cut off would take over from a healthy leader, and nobody could reach it.
WITNESSES=${WITNESSES:-gateway:8000 jaeger:16686 flight:8001 hotel:8001 prometheus:9090}
SEEN=0; ROLE=; PID=      # SEEN: when the other copy was last there, in $SECONDS
ME="$POSTGRES_USER"
REMOTE=${REMOTE:-}              # the leading Postgres of the other region

say() { echo "$(date -u +%T) [$NODE] $*"; }
role() { cat "$C/role" 2>/dev/null || echo main; }
leader() { cat "$C/leader" 2>/dev/null; }
sync_state() { cat "$C/sync" 2>/dev/null || echo off; }
put() { echo "$2" > "$C/$1.$NODE" && mv "$C/$1.$NODE" "$C/$1"; }
# through stdin, so that each statement is its own transaction (ALTER SYSTEM needs that)
sql() { gosu postgres psql -X -q -At -U "$ME" -d postgres -p "$1" 2>/dev/null <<< "$2"; }
peer_leads() { pg_isready -q -h "$PEER" -p 5432 -t 2; }

connected() {
    local w
    for w in $WITNESSES; do
        timeout 1 bash -c "exec 3<>/dev/tcp/${w/:/\/}" 2>/dev/null && return 0
    done
    return 1
}

# take FROM TO [SYNC]: change the leader, but only if it is still FROM (and sync is still SYNC)
take() {
    (   flock 9
        [ "$(leader)" = "$1" ] && { [ -z "${3:-}" ] || [ "$(sync_state)" = "$3" ]; } || exit 1
        put leader "$2"
    ) 9>"$C/lock"
}
# set_sync on|off: only the leader may
set_sync() {
    (   flock 9
        [ "$(leader)" = "$NODE" ] || exit 1
        put sync "$1"
    ) 9>"$C/lock"
}

start() {   # start PORT [postgres options]
    local port=$1; shift
    grep -q "^include '$CONF/common.conf'" "$PGDATA/postgresql.conf" \
        || echo "include '$CONF/common.conf'" >> "$PGDATA/postgresql.conf"
    gosu postgres postgres -D "$PGDATA" -p "$port" "$@" &
    PID=$!
    until sql "$port" 'SELECT 1' >/dev/null; do
        kill -0 "$PID" 2>/dev/null || return 1
        sleep 0.2
    done
}
stop() {
    [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null && gosu postgres pg_ctl -D "$PGDATA" stop -m "${1:-fast}" -t 25 >/dev/null
    PID=
}

# The follower is lost, and not me. If I am, it must keep its right to take over. If there is
# no witness at all, go on after a while.
gone() {
    [ $((SECONDS - SEEN)) -ge "$PATIENCE" ] && { connected || [ $((SECONDS - SEEN)) -ge $((6 * PATIENCE)) ]; }
}

lead() {
    ROLE=leader; SEEN=$SECONDS
    local waits=
    set_sync off || return
    rm -f "$PGDATA/standby.signal"
    start 5432 || { say "Postgres did not start"; exit 1; }
    # a lone leader must be able to do this, so don't wait for the follower
    sql 5432 "SET synchronous_commit = local;
        ALTER SYSTEM SET synchronous_standby_names = '';
        SELECT pg_reload_conf();
        DO \$\$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'replicator') THEN
                CREATE ROLE replicator LOGIN REPLICATION; END IF; END \$\$;
        ALTER ROLE replicator PASSWORD '$REPLICATION_PASSWORD'" >/dev/null
    say "leading"
    while sleep 1; do
        if [ "$(leader)" != "$NODE" ]; then
            say "$PEER leads now, so I step down"; stop immediate; return
        fi
        [ "$(role)" = main ] || { say "this region becomes a copy"; stop; return; }
        kill -0 "$PID" 2>/dev/null || { say "Postgres stopped"; exit 1; }
        local seen
        seen=$(sql 5432 "SELECT sync_state FROM pg_stat_replication
                         WHERE application_name = '$PEER' AND state = 'streaming' LIMIT 1")
        if [ -z "$seen" ]; then
            # "off" already: it stopped cleanly and gave up its right to take over
            if [ -n "$waits" ] && { [ "$(sync_state)" = off ] || gone; } && set_sync off; then
                # from now on the follower must not take over by itself
                sql 5432 "ALTER SYSTEM SET synchronous_standby_names = ''; SELECT pg_reload_conf()" >/dev/null
                waits=
                say "WARNING: $PEER is gone, so commits don't wait for it any more"
            fi
        else
            SEEN=$SECONDS
            if [ "$seen" != sync ]; then
                waits=1
                sql 5432 "ALTER SYSTEM SET synchronous_standby_names = '\"$PEER\"'; SELECT pg_reload_conf()" >/dev/null
            elif [ "$(sync_state)" != on ] && set_sync on; then
                say "$PEER has everything; every commit waits for it"
            fi
        fi
    done
}

copy_leader() {
    until peer_leads; do say "waiting for $PEER to copy its data"; sleep 2; [ "$(leader)" = "$PEER" ] || return 1; done
    say "copying all data from $PEER"
    find "$PGDATA" -mindepth 1 -delete
    fetch "$PEER" || return 1
    rmdir "$PGDATA" && mv "$PGDATA.new" "$PGDATA"
}
# A copy without standby.signal would start as a leader of its own, with its own history. So the new
# data gets its place only when it is complete and has that mark.
fetch() {
    rm -rf "$PGDATA.new"; install -d -o postgres -g postgres -m 700 "$PGDATA.new"
    PGPASSWORD="$REPLICATION_PASSWORD" gosu postgres pg_basebackup -h "$1" -p 5432 -U replicator \
        -D "$PGDATA.new" -X stream -c fast || { sleep 2; return 1; }
    gosu postgres touch "$PGDATA.new/standby.signal"
}

follow() {
    ROLE=follower
    local idle=0 alone=
    if [ ! -s "$PGDATA/PG_VERSION" ]; then
        copy_leader || return
    elif [ ! -f "$PGDATA/standby.signal" ]; then    # it led before: undo what only it has
        until peer_leads; do sleep 1; [ "$(leader)" = "$PEER" ] || return; done
        PGPASSWORD="$POSTGRES_PASSWORD" gosu postgres pg_rewind -D "$PGDATA" \
            --source-server="host=$PEER port=5432 user=$ME dbname=postgres" \
            2>&1 | tail -2
        [ "${PIPESTATUS[0]}" = 0 ] || copy_leader || return
    fi
    gosu postgres touch "$PGDATA/standby.signal"
    start 5433 -c primary_conninfo="host=$PEER port=5432 user=replicator password=$REPLICATION_PASSWORD application_name=$NODE connect_timeout=3" \
        || { say "could not follow, copying again"; stop; copy_leader; return; }
    say "following $PEER"
    SEEN=$SECONDS
    while sleep 1; do
        kill -0 "$PID" 2>/dev/null || { say "Postgres stopped"; return; }
        [ "$(role)" = main ] || { stop; return; }
        if [ "$(leader)" = "$NODE" ]; then promote; return; fi
        if peer_leads; then
            SEEN=$SECONDS; alone=
            if [ "$(sql 5433 "SELECT count(*) FROM pg_stat_wal_receiver WHERE status = 'streaming'")" = 1 ]
            then idle=0; else idle=$((idle + 1)); fi
            if [ $idle -ge 30 ]; then
                say "can't follow $PEER any more"; stop; copy_leader; return
            fi
        else
            if [ $((SECONDS - SEEN)) -lt "$PATIENCE" ]; then continue; fi
            if ! connected; then
                [ -n "$alone" ] || say "WARNING: I can't reach anything, so $PEER may be fine. I don't take over"
                alone=1
            elif take "$PEER" "$NODE" on; then
                say "$PEER is gone, so I take over"; promote; return
            fi
        fi
    done
}

promote() {
    gosu postgres pg_ctl -D "$PGDATA" promote -w -t 30 >/dev/null || say "promotion failed"
    stop        # it comes back on the leader's port
}

remote() { PGPASSWORD="$POSTGRES_PASSWORD" psql -X -q -At -h "$REMOTE" -p 5432 -U "$ME" -d postgres -c "$1" 2>/dev/null; }

copy_remote() {     # into a new folder, so that a broken connection leaves the old data alone
    say "copying all data from $REMOTE"
    fetch "$REMOTE" || return 1
    if [ -s "$PGDATA/PG_VERSION" ]; then    # it may hold changes that nobody else has
        rm -rf "$(dirname "$PGDATA")"/replaced-*
        mv "$PGDATA" "$(dirname "$PGDATA")/replaced-$(date -u +%Y%m%dT%H%M%SZ)"
    else rm -rf "$PGDATA"; fi
    mv "$PGDATA.new" "$PGDATA"
}

shadow() {
    ROLE=copy
    local idle=0
    if [ ! -f "$PGDATA/standby.signal" ]; then
        until remote 'SELECT 1' >/dev/null; do sleep 1; [ "$(role)" = copy ] || return; done
        copy_remote || return
    fi
    start 5433 -c primary_conninfo="host=$REMOTE port=5432 user=replicator password=$REPLICATION_PASSWORD application_name=region-$REGION connect_timeout=3" \
        || { say "Postgres did not start as a copy"; sleep 5; return; }
    say "following the other region ($REMOTE)"
    while sleep 1; do
        kill -0 "$PID" 2>/dev/null || { say "Postgres stopped"; return; }
        if [ "$(role)" = main ]; then say "this region takes over"; promote; return; fi
        if [ "$(sql 5433 "SELECT count(*) FROM pg_stat_wal_receiver WHERE status = 'streaming'")" = 1 ]; then idle=0; continue; fi
        [ -n "$(remote 'SELECT 1')" ] && idle=$((idle + 1)) || idle=0
        if [ $idle -ge 30 ]; then       # it is there, but this copy can't go on from where it is
            if [ "$(remote 'SELECT system_identifier FROM pg_control_system()')" = "$(sql 5433 'SELECT system_identifier FROM pg_control_system()')" ]; then
                stop; copy_remote; return
            fi
            say "WARNING: $REMOTE is another database, so I keep my data and don't follow it"; idle=0
        fi
    done
}

idle() {        # the second copy of a region that is a copy itself
    ROLE=idle
    while [ "$(role)" = copy ]; do sleep 1; done
    [ "$(leader)" = "$NODE" ] || copy_leader
}

terminate() {
    trap '' TERM INT
    if [ "$ROLE" = leader ] && [ "$(sync_state)" = on ]; then
        stop                    # a clean stop sends everything to the follower first
        take "$NODE" "$PEER" on && say "handed over to $PEER"
    else
        stop
        # let the leader go on at once: without me, commits need not wait
        (flock 9; [ "$(leader)" = "$PEER" ] && [ "$ROLE" = follower ] && put sync off) 9>"$C/lock"
    fi
    exit 0
}

case "${1:-run}" in
health)
    if [ "$(role)" = copy ]; then [ "$(leader)" != "$NODE" ] || pg_isready -q -p 5433
    elif [ "$(leader)" = "$NODE" ]; then pg_isready -q -p 5432; else
        [ "$(sql 5433 "SELECT count(*) FROM pg_stat_wal_receiver WHERE status = 'streaming'")" = 1 ]; fi ;;
status)
    if [ "$(role)" = copy ]; then
        echo "copy of the other region, $(sql 5433 "SELECT CASE WHEN EXISTS (SELECT FROM pg_stat_wal_receiver WHERE status = 'streaming') THEN 'connected' ELSE 'NOT connected' END || ', newest change: ' || coalesce(to_char(pg_last_xact_replay_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), 'none') || ' UTC'")"
        exit 0; fi
    echo "leader: $(leader), every commit is on both copies: $(sync_state)" ;;
promote)    # by hand, also when "sync" is off: the last commits may then be missing
    [ "$(leader)" = "$NODE" ] && { echo "$NODE leads already"; exit 0; }
    [ "$(sync_state)" = on ] || [ "${2:-}" = --lose-data ] || {
        echo "$NODE may miss the last commits. To accept that: ha.sh promote --lose-data"; exit 1; }
    take "$PEER" "$NODE" && echo "$NODE takes over" ;;
become)     # by deploy/geo/region.py
    case "${2:-}" in main|copy) put role "$2" ;; *) echo "main or copy"; exit 1 ;; esac ;;
run)
    trap terminate TERM INT
    chown postgres:postgres "$C"; chmod 700 "$C"
    [ -n "${FIRST:-}" ] && (flock 9; [ -s "$C/leader" ] || put leader "$NODE") 9>"$C/lock"
    [ -z "${START_AS:-}" ] || (flock 9; [ -s "$C/role" ] || put role "$START_AS") 9>"$C/lock"
    until [ -s "$C/leader" ]; do sleep 0.5; done
    if [ "$(role)" = main ] && [ "$(leader)" = "$NODE" ] && [ ! -s "$PGDATA/PG_VERSION" ]; then docker-ensure-initdb.sh || exit 1; fi
    mkdir -p "$PGDATA"; chown postgres:postgres "$PGDATA"; chmod 700 "$PGDATA"
    while :; do
        if [ "$(role)" = copy ]; then
            if [ "$(leader)" = "$NODE" ]; then shadow; else idle; fi
        elif [ "$(leader)" = "$NODE" ]; then lead; else follow; fi
        sleep 0.2
    done ;;
esac
