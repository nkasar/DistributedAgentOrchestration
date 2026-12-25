from __future__ import annotations

import uuid


def confirmation_code(prefix: str) -> str:
    """A short random code such as FL3A9C1E. The store checks that it is unused."""
    return prefix + uuid.uuid4().hex[:6].upper()
