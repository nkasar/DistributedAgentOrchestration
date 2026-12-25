"""Tiny rule-based NLU helpers used by the offline (mock) brains.

They are intentionally simple and transparent: each function looks for one
kind of fact in free text. Functions named ``explicit_*`` only fire on clear
phrasing ("from Boston", "for 3 nights"); ``bare_*`` variants accept a bare
answer ("Boston", "3") and are only used for the question just asked.
"""
from __future__ import annotations

import re
from datetime import date, timedelta

from ..services.catalog import CITIES, CODES, normalize_city

_CITY_NAMES = sorted(CITIES, key=len, reverse=True)
_CITY_ALT = "|".join(re.escape(c) for c in _CITY_NAMES)
_CITY_RE = re.compile(rf"\b({_CITY_ALT})\b", re.I)
_CODE_RE = re.compile(r"\b([A-Z]{3})\b")

MONTHS = {m: i + 1 for i, m in enumerate(
    ["january", "february", "march", "april", "may", "june", "july", "august",
     "september", "october", "november", "december"])}
MONTHS.update({m[:3]: n for m, n in list(MONTHS.items())})
MONTHS["sept"] = 9
_MONTH_ALT = "|".join(sorted(MONTHS, key=len, reverse=True))

NUMBER_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6,
                "seven": 7, "eight": 8, "nine": 9, "ten": 10, "a": 1, "an": 1, "single": 1}
_NUM = r"(\d{1,2}|one|two|three|four|five|six|seven|eight|nine|ten|a|an|single)"


def _to_int(token: str) -> int:
    return int(token) if token.isdigit() else NUMBER_WORDS[token.lower()]


# ------------------------------------------------------------------ cities
def find_cities(text: str) -> list[str]:
    """All known cities/codes mentioned, in order of appearance."""
    hits: list[tuple[int, str]] = [(m.start(), m.group(1).title()) for m in _CITY_RE.finditer(text)]
    hits += [(m.start(), CODES[m.group(1)].title()) for m in _CODE_RE.finditer(text) if m.group(1) in CODES]
    return [c for _, c in sorted(hits)]


def city_after(text: str, *keywords: str) -> str | None:
    kw = "|".join(keywords)
    # look-ahead so a long tail ("to fly from New York to") never swallows the next keyword
    for m in re.finditer(rf"\b(?:{kw})\s+(?:the\s+)?(?=(\w[\w ]{{1,20}}))", text, re.I):
        tail = m.group(1)
        hit = re.match(rf"({_CITY_ALT})\b", tail, re.I)
        if hit:
            return normalize_city(hit.group(1))
        code = re.match(r"([A-Z]{3})\b", tail)  # IATA codes only when written in capitals
        if code and code.group(1) in CODES:
            return normalize_city(code.group(1))
    return None


def bare_city(text: str) -> str | None:
    cities = find_cities(text)
    return cities[0] if len(set(cities)) == 1 else None


# ------------------------------------------------------------------- dates
def _resolve(year: int | None, month: int, day: int, today: date) -> date | None:
    try:
        if year:
            return date(year, month, day)
        d = date(today.year, month, day)
        return d if d >= today else date(today.year + 1, month, day)
    except ValueError:
        return None


def extract_dates(text: str, today: date | None = None) -> list[str]:
    """ISO dates mentioned in the text, in order of appearance."""
    today = today or date.today()
    found: list[tuple[int, date]] = []
    for m in re.finditer(r"\b(\d{4})-(\d{1,2})-(\d{1,2})\b", text):
        d = _resolve(int(m.group(1)), int(m.group(2)), int(m.group(3)), today)
        if d:
            found.append((m.start(), d))
    month_day = rf"\b({_MONTH_ALT})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?(?:,?\s+(\d{{4}}))?\b"
    for m in re.finditer(month_day, text, re.I):
        d = _resolve(int(m.group(3)) if m.group(3) else None, MONTHS[m.group(1).lower()],
                     int(m.group(2)), today)
        if d:
            found.append((m.start(), d))
    day_month = rf"\b(\d{{1,2}})(?:st|nd|rd|th)?\s+(?:of\s+)?({_MONTH_ALT})\b\.?(?:,?\s+(\d{{4}}))?"
    for m in re.finditer(day_month, text, re.I):
        d = _resolve(int(m.group(3)) if m.group(3) else None, MONTHS[m.group(2).lower()],
                     int(m.group(1)), today)
        if d:
            found.append((m.start(), d))
    for m in re.finditer(r"\b(today|tomorrow)\b", text, re.I):
        found.append((m.start(), today + timedelta(days=1 if m.group(1).lower() == "tomorrow" else 0)))
    seen, ordered = set(), []
    for _, d in sorted(found, key=lambda x: x[0]):
        if d not in seen:
            seen.add(d)
            ordered.append(d.isoformat())
    return ordered


# ----------------------------------------------------------------- numbers
_SOLO = re.compile(r"\b(just me|only me|myself|by myself|alone|solo|just one)\b", re.I)


def explicit_party_size(text: str) -> int | None:
    m = re.search(rf"\b{_NUM}\s+(?:people|persons?|passengers?|adults?|travell?ers?|guests?|pax|of us|tickets?)\b",
                  text, re.I)
    if m:
        return _to_int(m.group(1))
    if re.search(r"\b(?:for\s+)?(?:a\s+)?couple\b|\bme and my (?:wife|husband|partner|friend)\b", text, re.I):
        return 2
    if _SOLO.search(text):
        return 1
    return None


def explicit_nights(text: str) -> int | None:
    m = re.search(rf"\b{_NUM}\s+nights?\b", text, re.I)
    if m:
        return _to_int(m.group(1))
    m = re.search(rf"\b{_NUM}\s+weeks?\b", text, re.I)
    if m:
        return 7 * _to_int(m.group(1))
    return None


def nights(text: str, today: date | None = None) -> int | None:
    """Nights of a stay: "4 nights", "a week", or the time between two dates."""
    n = explicit_nights(text)
    if n is not None:
        return n
    dates = extract_dates(text, today)
    if len(dates) >= 2:
        delta = (date.fromisoformat(dates[1]) - date.fromisoformat(dates[0])).days
        return delta if delta > 0 else None
    return None


def bare_int(text: str) -> int | None:
    nums = re.findall(rf"\b{_NUM}\b", text, re.I)
    nums = [n for n in nums if n.lower() not in ("a", "an")]
    return _to_int(nums[0]) if len(nums) == 1 else None


# ------------------------------------------------------------------ choice
ORDINALS = {"first": 0, "1st": 0, "second": 1, "2nd": 1, "third": 2, "3rd": 2}


def parse_choice(text: str, options: list[dict], id_key: str, price_key: str = "total_price",
                 label_keys: tuple[str, ...] = ()) -> int | None:
    t = text.lower()
    n = len(options)
    if re.search(r"\b(cheapest|lowest price|least expensive|cheaper one)\b", t):
        return min(range(n), key=lambda i: options[i][price_key])
    if re.search(r"\b(most expensive|priciest|best|luxur)", t):
        return max(range(n), key=lambda i: options[i][price_key])
    for i, opt in enumerate(options):
        if str(opt[id_key]).lower() in t:
            return i
        for k in label_keys:
            if str(opt.get(k, "")).lower() and str(opt[k]).lower() in t:
                return i
    for word, idx in ORDINALS.items():
        if re.search(rf"\b{word}\b", t) and idx < n:
            return idx
    if re.search(r"\blast\b", t):
        return n - 1
    m = re.search(r"(?:option|number|no\.?|#)\s*(\d)\b", t) or (
        re.fullmatch(r"\s*(\d)\s*[.!]?\s*", t))
    if m and 1 <= int(m.group(1)) <= n:
        return int(m.group(1)) - 1
    return None


# -------------------------------------------------------------------- names
_NAME_RE = r"([A-Za-z][A-Za-z'\-]+(?:\s+[A-Za-z][A-Za-z'\-]+){0,3})"


def explicit_name(text: str) -> str | None:
    m = re.search(rf"\b(?:my name is|name is|name's|under the name|under|passenger is|guest is|booked for)\s+{_NAME_RE}",
                  text, re.I)
    return m.group(1).strip().title() if m else None


def bare_name(text: str) -> str | None:
    t = re.sub(r"^\s*(it's|it is|i'm|i am|this is|name:)\s+", "", text.strip(), flags=re.I)
    t = t.strip(" .!")
    if re.fullmatch(_NAME_RE, t) and len(t) <= 60:
        return t.title()
    return explicit_name(text)


# --------------------------------------------------------------------- misc
def is_yes(text: str) -> bool:
    return bool(re.search(r"\b(yes|yeah|yep|sure|ok|okay|please do|go ahead|sounds good|absolutely|of course)\b",
                          text, re.I))


def is_no(text: str) -> bool:
    return bool(re.search(r"\b(no|nope|nah|not now|no thanks|don't|do not|skip)\b", text, re.I))


def is_retry(text: str) -> bool:
    """Nothing but "try again": the traveller wants the last request repeated."""
    return bool(re.fullmatch(r"\W*(?:(?:yes|ok|okay|please)\W+)*(?:re-?try|once more|again"
                             r"|(?:try|check|do)(?:\s+(?:it|that))?\s+again)(?:\W+please)?\W*",
                             text, re.I))


def wants_cancel(text: str) -> bool:
    return bool(re.search(r"\b(cancel|never ?mind|forget it|stop)\b", text, re.I))


_QUESTION_START = re.compile(
    r"^\s*(what|what's|whats|how|can|could|do|does|did|is|are|should|shall|where|when|which|"
    r"why|will|would|may|any|tell me|explain|i wonder)\b", re.I)
_BOOKING_INTENT = re.compile(
    r"\b(book|reserve|i want to (fly|go|travel)|i'd like to (fly|go|travel)|i need (a )?(flight|hotel)|"
    r"find me|fly(ing)? from|get me a)\b", re.I)
_HELP_TOPICS = re.compile(
    r"\b(baggage|luggage|bags?|suitcase|carry[- ]?on|liquids?|refunds?|polic(y|ies)|fees?|charges?|"
    r"visas?|passports?|esta|eta|etias|documents?|id|check[- ]?in|check[- ]?out|boarding|seats?|"
    r"insurance|jet ?lag|pets?|dogs?|cats?|infants?|bab(y|ies)|child(ren)?|kids?|wheelchair|"
    r"assistance|pregnan\w*|meals?|delay(s|ed)?|compensation|lost|tax(es)?|deposit|weather|safe(ty)?|"
    r"see|visit|sights?|museums?|food|eat|restaurants?|get around|transport|metro|subway|taxi|"
    r"airport|currency|money|tipping|tips?|neighbou?rhoods?|districts?|when to go|best time|"
    r"climate|language|plug|power|sim|phone|cancell?ation|change|missed)\b", re.I)


def is_question(text: str) -> bool:
    t = text.strip()
    return t.endswith("?") or bool(_QUESTION_START.match(t))


def is_help_question(text: str, mid_booking: bool = False) -> bool:
    """A general travel question for the help desk rather than a booking answer.

    While a specialist is waiting for an answer, only questions about a known help topic
    count, so "which one is nonstop?" still goes to the Flight Agent."""
    if not is_question(text) or _BOOKING_INTENT.search(text):
        return False
    return not mid_booking or bool(_HELP_TOPICS.search(text))


def confirmation_codes(text: str) -> list[str]:
    """Booking codes such as FL6133B2 (flight) or HT0DF610 (hotel)."""
    return re.findall(r"\b((?:FL|HT)[A-Z0-9]{6})\b", text.upper())


def mentions_hotel(text: str) -> bool:
    return bool(re.search(r"\b(hotel|room|stay|accommodation|place to sleep|lodging)\b", text, re.I))
