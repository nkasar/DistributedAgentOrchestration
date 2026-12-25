"""Finds the copies of a service: a name that several containers answer to, as in Docker."""
from __future__ import annotations

import ipaddress
import random
import socket
from urllib.parse import urlsplit, urlunsplit


def copies(url: str) -> list[tuple[str, str]]:
    """(URL, Host header) for each address behind the URL's host name, in random order.

    Only for plain http: a certificate is made out to the name, not to an address."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    unchanged = [(url, parts.netloc)]
    if parts.scheme != "http" or host == "localhost":
        return unchanged
    try:
        ipaddress.ip_address(host)
        return unchanged
    except ValueError:
        pass
    try:
        found = socket.getaddrinfo(host, parts.port or 80, type=socket.SOCK_STREAM)
    except OSError:
        return unchanged        # the call itself then reports the problem
    addresses = list(dict.fromkeys(info[4][0] for info in found))
    if len(addresses) < 2:
        return unchanged
    random.shuffle(addresses)
    port = f":{parts.port}" if parts.port else ""
    return [(urlunsplit(parts._replace(netloc=(f"[{a}]" if ":" in a else a) + port)), parts.netloc)
            for a in addresses]
