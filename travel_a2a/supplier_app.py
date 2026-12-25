"""A made-up supplier that belongs to neither region: `python main.py supplier`.

It does what the agents need from a real one: a repeated order with the same key makes no second
booking, orders can be listed and canceled, and the owner of the account decides which key works.
Real suppliers have no region numbers; there, "in charge" means exchanging the API key.
"""
from __future__ import annotations

import hmac
import json
import sqlite3
import threading
import time
from typing import Any

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .storage.codes import confirmation_code

SCHEMA = """
CREATE TABLE IF NOT EXISTS bookings (key TEXT PRIMARY KEY, code TEXT UNIQUE NOT NULL, kind TEXT NOT NULL,
    status TEXT NOT NULL, trip_id TEXT, details TEXT NOT NULL, made_by TEXT NOT NULL, at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS account (region TEXT NOT NULL, number INTEGER NOT NULL);
"""


class Order(BaseModel):
    kind: str
    prefix: str
    details: dict[str, Any]
    trip_id: str | None = None


class Charge(BaseModel):
    region: str
    number: int


def create_supplier(path: str, keys: dict[str, str], admin: str) -> FastAPI:
    app = FastAPI(title="Made-up supplier", docs_url=None, redoc_url=None, openapi_url=None)
    db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA synchronous = FULL")
    db.executescript(SCHEMA)
    lock = threading.RLock()        # one thing at a time: an order and a change of region can't mix

    def account() -> dict:
        row = db.execute("SELECT region, number FROM account").fetchone()
        return dict(row) if row else {"region": None, "number": 0}

    def known(authorization: str | None, region: str | None) -> str:
        expected = keys.get(region or "", "")
        if not expected or not hmac.compare_digest((authorization or "").encode(), f"Bearer {expected}".encode()):
            raise HTTPException(401, "unknown key")
        return region or ""

    def allowed(authorization: str | None, region: str | None, number: int) -> str:
        now = account()
        if (known(authorization, region), number) != (now["region"], now["number"]):
            raise NotAllowed(now)
        return region or ""

    class NotAllowed(Exception):
        pass

    @app.exception_handler(NotAllowed)
    async def not_allowed(_request: Any, e: NotAllowed) -> JSONResponse:
        return JSONResponse(e.args[0], 409)

    def shown(row: sqlite3.Row | None) -> dict:
        if row is None:
            raise HTTPException(404, "no such booking")
        return {**dict(row), "details": json.loads(row["details"])}

    def one(what: str, value: str) -> sqlite3.Row | None:
        return db.execute(f"SELECT * FROM bookings WHERE {what} = ?", (value,)).fetchone()

    @app.put("/bookings/{key:path}")
    def book(key: str, order: Order, authorization: str | None = Header(None),
             x_region: str | None = Header(None), x_region_number: int = Header(0)) -> dict:
        with lock:
            region = allowed(authorization, x_region, x_region_number)
            while one("key", key) is None:
                db.execute("INSERT OR IGNORE INTO bookings VALUES (?, ?, ?, 'confirmed', ?, ?, ?, ?)",
                           (key, confirmation_code(order.prefix), order.kind, order.trip_id,
                            json.dumps(order.details), f"{region}.{x_region_number}", time.time()))
            return shown(one("key", key))

    @app.get("/bookings/{key:path}")
    def by_key(key: str, authorization: str | None = Header(None), x_region: str | None = Header(None)) -> dict:
        with lock:
            known(authorization, x_region)
            return shown(one("key", key))

    @app.get("/bookings")
    def bookings(kind: str = "", days: float = 8, authorization: str | None = Header(None),
                 x_region: str | None = Header(None)) -> list[dict]:
        with lock:
            known(authorization, x_region)
            return [shown(r) for r in db.execute(
                "SELECT * FROM bookings WHERE (? = '' OR kind = ?) AND at > ? ORDER BY at",
                (kind, kind, time.time() - days * 86400))]

    @app.delete("/codes/{code}")
    def cancel(code: str, authorization: str | None = Header(None),
               x_region: str | None = Header(None), x_region_number: int = Header(0)) -> dict:
        with lock:
            allowed(authorization, x_region, x_region_number)
            db.execute("UPDATE bookings SET status = 'canceled' WHERE code = ?", (code,))
            return shown(one("code", code))

    @app.get("/account")
    def who(authorization: str | None = Header(None), x_region: str | None = Header(None)) -> dict:
        with lock:
            known(authorization, x_region)
            return account()

    @app.post("/account")
    def put_in_charge(charge: Charge, authorization: str | None = Header(None)) -> dict:
        """For the owner of the account. The number must rise, so that of two takeovers at the
        same time only one works. Repeating the same one is fine."""
        with lock:
            if not hmac.compare_digest((authorization or "").encode(), f"Bearer {admin}".encode()):
                raise HTTPException(401, "wrong password")
            now = account()
            if charge.region not in keys:
                raise HTTPException(400, "unknown region")
            if charge.model_dump() != now:
                if charge.number <= now["number"]:
                    raise NotAllowed(now)
                db.execute("BEGIN")
                db.execute("DELETE FROM account")
                db.execute("INSERT INTO account VALUES (?, ?)", (charge.region, charge.number))
                db.execute("COMMIT")
            return account()

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    return app


def run_supplier(args: Any) -> None:
    import os

    import uvicorn
    keys = dict(pair.split(":", 1) for pair in os.environ.get("A2A_SUPPLIER_KEYS", "").split(",") if pair)
    admin = os.environ.get("A2A_SUPPLIER_ADMIN", "")
    if not keys or not admin:
        raise SystemExit("Please set A2A_SUPPLIER_KEYS (region:key,...) and A2A_SUPPLIER_ADMIN.")
    uvicorn.run(create_supplier(args.data, keys, admin), host=args.host, port=args.port, log_level="warning")


def run_account(args: Any) -> None:
    """Inside the supplier's container: who may book, or change it."""
    import os
    import urllib.request
    admin = os.environ["A2A_SUPPLIER_ADMIN"]
    region, key = os.environ["A2A_SUPPLIER_KEYS"].split(",")[0].split(":", 1)
    if args.region:
        body = json.dumps({"region": args.region, "number": args.number}).encode()
        headers = {"Authorization": f"Bearer {admin}", "Content-Type": "application/json"}
    else:
        body, headers = None, {"Authorization": f"Bearer {key}", "X-Region": region}
    request = urllib.request.Request(f"http://127.0.0.1:{args.port}/account", data=body, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as answer:
            print(answer.read().decode())
    except urllib.error.HTTPError as e:
        raise SystemExit(f"refused: {e.read().decode()}") from None
