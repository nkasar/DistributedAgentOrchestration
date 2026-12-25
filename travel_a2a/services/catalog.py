"""Cities the mock inventory knows about."""
from __future__ import annotations

CITIES: dict[str, str] = {
    "new york": "JFK", "london": "LHR", "paris": "CDG", "tokyo": "HND",
    "san francisco": "SFO", "los angeles": "LAX", "chicago": "ORD", "seattle": "SEA",
    "boston": "BOS", "mumbai": "BOM", "delhi": "DEL", "dubai": "DXB",
    "singapore": "SIN", "rome": "FCO", "berlin": "BER", "sydney": "SYD",
    "toronto": "YYZ", "amsterdam": "AMS", "madrid": "MAD", "bangkok": "BKK",
}
CODES: dict[str, str] = {code: city for city, code in CITIES.items()}


def normalize_city(value: str) -> str | None:
    """Return the canonical, title-cased city name for a name or IATA code."""
    v = value.strip().lower()
    if v in CITIES:
        return v.title()
    if v.upper() in CODES:
        return CODES[v.upper()].title()
    return None


def code_for(city: str) -> str:
    return CITIES.get(city.lower(), city[:3].upper())
