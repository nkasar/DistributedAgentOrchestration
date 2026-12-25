"""Who is calling, and what they may do.

Services authenticate with bearer tokens. A token table is written as
``name:secret:scope+scope`` entries, separated by commas, for example
``worker:3f9c...:book+cancel+approve,reports:81aa...:``. Every valid token may talk to the
agent; the scopes below are needed for actions with consequences. They are checked where the
action happens, so no prompt can talk an agent past them.
"""
from __future__ import annotations

import hmac
from dataclasses import dataclass

BOOK, CANCEL, APPROVE = "book", "cancel", "approve"
SCOPES = frozenset({BOOK, CANCEL, APPROVE})
MIN_SECRET = 16


@dataclass(frozen=True)
class Caller:
    name: str
    scopes: frozenset[str] = frozenset()

    def may(self, scope: str) -> bool:
        return scope in self.scopes


LOCAL = Caller("local", SCOPES)     # same process, or a server without configured tokens


class TokenTable:
    def __init__(self, spec: str):
        self._entries: list[tuple[bytes, Caller]] = []
        for n, entry in enumerate(filter(None, (e.strip() for e in spec.split(","))), 1):
            name, _, rest = entry.partition(":")
            secret, _, scopes = rest.partition(":")
            granted = frozenset(filter(None, scopes.split("+")))
            # never echo the entry: it holds a secret
            if not name or len(secret) < MIN_SECRET:
                raise ValueError(f"token entry {n}: expected name:secret:scopes with a secret "
                                 f"of at least {MIN_SECRET} characters")
            if granted - SCOPES:
                raise ValueError(f"token entry {n} ({name}): scopes must be among {sorted(SCOPES)}")
            self._entries.append((secret.encode(), Caller(name, granted)))

    def __bool__(self) -> bool:
        return bool(self._entries)

    def authenticate(self, authorization: str | None) -> Caller | None:
        """The caller for an ``Authorization: Bearer ...`` header, or None."""
        scheme, _, given = (authorization or "").partition(" ")
        if scheme.lower() != "bearer":
            return None
        found = None
        for secret, caller in self._entries:    # compare with all: no timing hints
            if hmac.compare_digest(secret, given.strip().encode()):
                found = caller
        return found
