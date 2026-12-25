"""The agents' side of a supplier: the airline or hotel system that really holds the bookings.

Without A2A_SUPPLIER_URL there is none, and the agents' own table is all there is. The made-up
supplier for demos and tests is in supplier_app.py.
"""
from __future__ import annotations

import http.client
import json
import urllib.error
import urllib.request
from typing import Any
from urllib.parse import quote

from .storage.base import StorageError

TIMEOUT = 4.0       # less than an agent has for a message, also when it has to ask twice


class SupplierDown(StorageError):
    """No usable answer. A booking may have been made: ask again with the same key."""


class NotInCharge(Exception):
    """The supplier takes orders from another region now, under this number."""

    def __init__(self, number: int):
        super().__init__(f"the supplier has a newer region number: {number}")
        self.number = number


class Supplier:
    def __init__(self, url: str, region: str, key: str):
        self._url, self._region, self._key = url.rstrip("/"), region, key

    def _ask(self, method: str, path: str, body: dict | None = None, number: int = 0) -> Any:
        request = urllib.request.Request(
            self._url + path, method=method, data=None if body is None else json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self._key}", "Content-Type": "application/json",
                     "X-Region": self._region, "X-Region-Number": str(number)})
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT) as answer:
                return json.load(answer)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code == 409:
                raise NotInCharge(json.load(e)["number"]) from e
            raise SupplierDown(f"the supplier answered with HTTP {e.code}") from e
        except (OSError, http.client.HTTPException, ValueError) as e:
            raise SupplierDown(f"the supplier can't be reached: {type(e).__name__}") from e

    def book(self, key: str, kind: str, prefix: str, details: dict, trip_id: str | None, number: int) -> dict:
        """The same key returns the same booking."""
        return self._ask("PUT", f"/bookings/{quote(key, safe='')}", {
            "kind": kind, "prefix": prefix, "details": details, "trip_id": trip_id}, number)

    def by_key(self, key: str) -> dict | None:
        return self._ask("GET", f"/bookings/{quote(key, safe='')}")

    def cancel(self, code: str, number: int) -> dict | None:
        """Idempotent. None: the supplier doesn't know this booking."""
        return self._ask("DELETE", f"/codes/{quote(code, safe='')}", None, number)

    def bookings(self, kind: str, days: float) -> list[dict]:
        return self._ask("GET", f"/bookings?kind={kind}&days={days}")

    def account(self) -> dict:
        """{"region", "number"} of the region that may book."""
        return self._ask("GET", "/account")
