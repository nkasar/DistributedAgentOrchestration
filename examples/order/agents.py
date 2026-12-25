"""Three agents that fulfil an order together. They know nothing about each other, and nothing
about travel. Their records are in memory; a real agent would keep them in its database."""
from __future__ import annotations

import itertools

from travel_a2a.agents.action import ActionAgent, NeedsApproval, Refused

APPROVAL_OVER = 500


class Records:
    """What an agent has done. The key makes a repeated message find the work of the first one."""

    def __init__(self, prefix: str):
        self._prefix, self._ids, self.all = prefix, itertools.count(1), {}

    def add(self, key: str, **what) -> dict:
        self.all[key] = {"id": f"{self._prefix}-{next(self._ids)}", "status": "done", **what}
        return self.all[key]

    def undo(self, data: dict, key: str = "") -> dict:
        """Undo it, given its id. Safe to repeat."""
        for r in self.all.values():
            if r["id"] == data.get("id"):
                r["status"] = "undone"
                return r
        raise Refused(f"there is no {data.get('id')}")

    def standing(self) -> list[str]:
        return [r["id"] for r in self.all.values() if r["status"] == "done"]


def build_warehouse() -> ActionAgent:
    prices, records = {"lamp": 40.0, "desk": 300.0}, Records("RES")

    def reserve(data: dict, key: str) -> dict:
        """Reserve {item, count}."""
        item, count = data.get("item"), data.get("count", 1)
        if item not in prices or not isinstance(count, int) or not 1 <= count <= 10:
            raise Refused(f"We can't deliver {count} x {item}.")
        return records.add(key, item=item, count=count, price=prices[item] * count)
    return _agent("Warehouse", "Reserves goods", "reserve", reserve, "release", records)


def build_payment() -> ActionAgent:
    records = Records("PAY")

    def charge(data: dict, key: str) -> dict:
        """Charge {customer, amount}. A person has to approve large amounts."""
        amount = data["amount"]
        if amount > APPROVAL_OVER and not data.get("approved_by"):
            raise NeedsApproval(f"charging {data['customer']} ${amount:.2f}", amount)
        return records.add(key, customer=data["customer"], amount=amount)
    return _agent("Payment", "Charges customers", "charge", charge, "refund", records)


def build_shipping() -> ActionAgent:
    records = Records("SHIP")

    def ship(data: dict, key: str) -> dict:
        """Ship {reservation, to}."""
        if data["to"] == "Atlantis":
            raise Refused("We don't ship to Atlantis.")
        return records.add(key, reservation=data["reservation"], to=data["to"])
    return _agent("Shipping", "Sends parcels", "ship", ship, "recall", records)


def _agent(name, description, action, do, reverse, records) -> ActionAgent:
    agent = ActionAgent(name, description, {action: do, reverse: records.undo}, undoing=(reverse,),
                        find=lambda key: records.all.get(key), undo=records.undo)
    agent.records = records
    return agent


BUILDERS = {"warehouse": build_warehouse, "payment": build_payment, "shipping": build_shipping}
