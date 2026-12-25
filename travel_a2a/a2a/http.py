"""Minimal stdlib HTTP binding for an A2AServer."""
from __future__ import annotations

import json
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Iterator
from urllib.parse import parse_qs, urlsplit

from .. import metrics, telemetry
from ..auth import LOCAL, TokenTable
from .client import AGENT_CARD_PATH, VERSION_HEADER
from .server import BUSY, PARSE_ERROR, A2AError, A2AServer


READY_FOR = 2.0         # seconds that the answer of the readiness check is reused


class AgentHTTPServer(ThreadingHTTPServer):
    """Knows its running calls, so that it can finish them before it stops."""

    def __init__(self, address: tuple[str, int], handler: type,
                 storage_works: Callable[[], bool] | None = None):
        super().__init__(address, handler)
        self._storage_works = storage_works
        self._asked, self._works = float("-inf"), True
        self._asking = threading.Lock()
        self._running = 0
        self._idle = threading.Condition()
        self.stopping = False

    @contextmanager
    def call(self) -> Iterator[None]:
        with self._idle:
            self._running += 1
        try:
            yield
        finally:
            with self._idle:
                self._running -= 1
                self._idle.notify_all()

    def ready(self) -> bool:
        """Can this copy do any work? Being alive is not enough: it needs its database."""
        if self.stopping:
            return False
        if self._storage_works is None:
            return True
        with self._asking:
            if time.monotonic() - self._asked >= READY_FOR:
                self._works = self._storage_works()
                self._asked = time.monotonic()
            return self._works

    def finish(self, seconds: float) -> bool:
        """Take no new calls and wait for the running ones. False if some are still running."""
        self.stopping = True
        self.shutdown()             # stops accepting ...
        self.server_close()         # ... and lets callers find another copy at once
        with self._idle:
            return self._idle.wait_for(lambda: not self._running, seconds)


def make_http_server(a2a: A2AServer, host: str = "127.0.0.1", port: int = 0,
                     tokens: TokenTable | None = None, max_calls: int = 0) -> AgentHTTPServer:
    """With ``tokens``, every call needs a bearer token. The Agent Card stays public and says so.
    ``max_calls`` run at the same time; the others are told to try again later (0 = no limit).
    /healthz says that this copy is alive, /readyz that it can work."""
    a2a.card.bearer_auth = bool(tokens)
    slots = threading.BoundedSemaphore(max_calls) if max_calls else None

    class Handler(BaseHTTPRequestHandler):
        timeout = 30        # a client that stops sending must not hold a thread for ever

        def _send(self, status: int, body: dict, headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            if self.path == AGENT_CARD_PATH:
                self._send(200, a2a.card.to_dict())
            elif self.path == "/healthz":
                self._send(200, {"status": "ok"})
            elif self.path == "/metrics":
                metrics.AGENT_READY.set(httpd.ready())
                body, kind = metrics.page()
                self.send_response(200)
                self.send_header("Content-Type", kind)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/readyz":
                ready = httpd.ready()
                self._send(200 if ready else 503, {"ready": ready})
            else:
                self._send(404, {"error": "not found"})

        def _later(self, request: object, why: str) -> None:
            error = A2AError(BUSY, why).to_dict()
            self._send(503, {"jsonrpc": "2.0", "error": error,
                             "id": request.get("id") if isinstance(request, dict) else None},
                       {"Retry-After": "1"})

        def do_POST(self) -> None:  # noqa: N802
            with httpd.call():
                self._post()

        def _post(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length)       # read it even if refused, to answer cleanly
            caller = tokens.authenticate(self.headers.get("Authorization")) if tokens else LOCAL
            if caller is None:
                self._send(401, {"error": "a valid bearer token is required"},
                           {"WWW-Authenticate": "Bearer"})
                return
            try:
                request = json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                self._send(200, {"jsonrpc": "2.0", "id": None,
                                 "error": {"code": PARSE_ERROR, "message": "parse error"}})
                return
            # A2A-Version may come as a header or as a query parameter
            version = self.headers.get(VERSION_HEADER)
            if version is None and "?" in self.path:
                query = parse_qs(urlsplit(self.path).query)
                version = (query.get(VERSION_HEADER) or [None])[0]
            method = request.get("method") if isinstance(request, dict) else None
            if not httpd.ready():
                self._later(request, "this copy can't work at the moment, try another one or later")
                return
            if slots and not slots.acquire(blocking=False):     # better a quick no than a long queue
                self._later(request, "too many calls at the moment, try again later")
                return
            try:
                with telemetry.span(f"A2A {method}", headers=dict(self.headers)):
                    answer = a2a.handle_rpc(request, version, caller=caller)
            finally:
                if slots:
                    slots.release()
            self._send(200, answer)

        def log_message(self, *args) -> None:  # keep the console clean
            pass

    httpd = AgentHTTPServer((host, port), Handler, a2a.storage_works)
    host_, port_ = httpd.server_address[:2]
    a2a.card.url = f"http://{host_}:{port_}/"
    return httpd


def serve_in_background(a2a: A2AServer, host: str = "127.0.0.1", port: int = 0,
                        tokens: TokenTable | None = None, max_calls: int = 0) -> AgentHTTPServer:
    httpd = make_http_server(a2a, host, port, tokens, max_calls)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd
