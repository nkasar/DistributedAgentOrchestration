"""Prepares the database of the distributed system: one login per service.

    flight, hotel, help   each owns a schema with its tasks, conversations and bookings
    trips                 workers and web: event log and circuit breakers. Of the bookings it can
                          read only what the reconciliation job needs, and change nothing
    monitor               state of the replication, and its own log of alerts
    temporal              owns Temporal's two databases

A login finds its own schema by itself, because Postgres looks in the schema named like the
user first. So the agents need no setting for this. Safe to run again: at every start, and to
change passwords.
"""
from __future__ import annotations

import os
import time

import psycopg
from psycopg import sql

from ..region import SCHEMA as REGION_SCHEMA
from .postgres import SCHEMA

AGENTS = ("flight", "hotel", "help")
LOGINS = (*AGENTS, "trips", "monitor", "temporal")
_LOCK = 7_310_562_202


def passwords() -> dict[str, str]:
    """From A2A_DB_PASSWORD_FLIGHT and so on."""
    found = {name: os.environ.get(f"A2A_DB_PASSWORD_{name.upper()}", "") for name in LOGINS}
    missing = [f"A2A_DB_PASSWORD_{name.upper()}" for name, value in found.items() if not value]
    if missing:
        raise SystemExit("Please set " + ", ".join(missing))
    return found


def set_up(admin_url: str, secrets: dict[str, str], prefix: str = "", region: str = "") -> None:
    """The first ``region`` to call this is in charge. ``prefix`` keeps the logins of a test apart; they belong to the whole server."""
    name = {login: sql.Identifier(prefix + login) for login in LOGINS}
    with psycopg.connect(admin_url, autocommit=True, connect_timeout=5) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (_LOCK,))
        database = sql.Identifier(conn.info.dbname)
        for login in LOGINS:
            if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (prefix + login,)).fetchone():
                conn.execute(sql.SQL("CREATE ROLE {}").format(name[login]))
            conn.execute(sql.SQL("ALTER ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}")
                         .format(name[login], sql.Literal(secrets[login])))
        conn.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(database))
        for login in (*AGENTS, "trips", "monitor"):
            conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(database, name[login]))
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {0} AUTHORIZATION {0}").format(name[login]))
        conn.execute(sql.SQL("GRANT pg_read_all_stats TO {}").format(name["monitor"]))
        for agent in AGENTS:        # the agent would create them too; the view needs them now
            with conn.transaction():
                conn.execute(sql.SQL("SET LOCAL ROLE {}").format(name[agent]))
                conn.execute(sql.SQL("SET LOCAL search_path = {}").format(name[agent]))
                conn.execute(SCHEMA)
        if region:
            conn.execute(REGION_SCHEMA)
            conn.execute("INSERT INTO region.state (number, in_charge) VALUES (1, %s) ON CONFLICT DO NOTHING",
                         (region,))
            everyone = sql.SQL(", ").join(name[login] for login in (*AGENTS, "trips", "monitor"))
            conn.execute(sql.SQL("GRANT USAGE ON SCHEMA region TO {}").format(everyone))
            conn.execute(sql.SQL("GRANT SELECT ON region.state TO {}").format(everyone))
            conn.execute(sql.SQL("GRANT UPDATE (replaced_by) ON region.state TO {}, {}").format(
                name["flight"], name["hotel"]))
        rows = sql.SQL(" UNION ALL ").join(
            sql.SQL("SELECT agent, confirmation, trip_id, status, created_at, conflict FROM {}.bookings")
            .format(name[agent]) for agent in AGENTS)
        conn.execute(sql.SQL("CREATE OR REPLACE VIEW {}.bookings AS {}").format(name["trips"], rows))
        conn.execute(sql.SQL("GRANT SELECT ON {0}.bookings TO {0}").format(name["trips"]))
        for db in ("temporal", "temporal_visibility"):
            if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (prefix + db,)).fetchone():
                conn.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(prefix + db), name["temporal"]))
            conn.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(
                sql.Identifier(prefix + db)))


def run(admin_url: str, patience: float = 60) -> None:
    secrets, until = passwords(), time.monotonic() + patience
    while True:
        try:
            set_up(admin_url, secrets, region=os.environ.get("A2A_REGION", ""))
            break
        except psycopg.OperationalError:        # another copy may be taking over
            if time.monotonic() > until:
                raise
            time.sleep(1)
    print("The database is ready: one login per service.")
