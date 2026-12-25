"""A2A client side: an A2AClient over a pluggable transport."""
from __future__ import annotations

import contextvars
import errno
import http.client
import itertools
import json
import time
import urllib.error
import urllib.request
from typing import Any, Protocol
from urllib.parse import urlsplit

from .. import telemetry
from ..copies import copies
from .models import PROTOCOL_VERSION, AgentCard, Artifact, Message, Task, TaskState, TaskStatus
from .server import BUSY, INTERNAL_ERROR, SETTLE_METHOD, A2AError, A2AServer

AGENT_CARD_PATH = "/.well-known/agent-card.json"
VERSION_HEADER = "A2A-Version"
# time.monotonic() at which the caller stops waiting. HTTP calls end before it, so that no
# thread keeps waiting for an answer that nobody wants any more.
deadline: contextvars.ContextVar[float | None] = contextvars.ContextVar("deadline", default=None)


class A2AAuthError(A2AError):
    """The agent refused our token. Trying again won't help."""


class Transport(Protocol):
    def rpc(self, payload: dict[str, Any]) -> dict[str, Any]: ...
    def fetch_card(self) -> dict[str, Any]: ...


class InProcessTransport:
    """Calls the server object directly, but round-trips through JSON so the
    payloads are exactly what would be sent over the network."""

    def __init__(self, server: A2AServer):
        self.server = server

    def rpc(self, payload: dict[str, Any]) -> dict[str, Any]:
        wire_request = json.loads(json.dumps(payload))
        return json.loads(json.dumps(self.server.handle_rpc(wire_request, PROTOCOL_VERSION)))

    def fetch_card(self) -> dict[str, Any]:
        return json.loads(json.dumps(self.server.card.to_dict()))


def _origin(url: str) -> tuple:
    parts = urlsplit(url)
    return parts.scheme, parts.hostname, parts.port


def _not_sent(e: Exception) -> bool:
    """Nobody listens there, so the request can't have been received."""
    reason = getattr(e, "reason", e)
    return isinstance(reason, ConnectionRefusedError) or (
        isinstance(reason, OSError) and reason.errno in (errno.EHOSTUNREACH, errno.ENETUNREACH))


def not_sent(e: A2AError) -> bool:
    """It is certain that the agent did not receive the request."""
    return e.__cause__ is not None and _not_sent(e.__cause__)


class HttpTransport:
    """``base_url`` is where the Agent Card is served. JSON-RPC calls go to the URL the
    card publishes in ``supportedInterfaces`` (falling back to ``base_url``).

    If several copies answer to the name, a call goes to a random one. It moves on to the next
    one only when it is certain that nothing was done: the copy is gone, or says "busy"."""

    def __init__(self, base_url: str, timeout: float = 600.0, token: str = ""):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._token = token
        self.rpc_url: str | None = None

    def _request(self, url: str, body: bytes | None) -> dict[str, Any]:
        *others, last = copies(url)
        for address, host in others:
            try:
                answer = self._ask(url, address, host, body)
            except A2AError as e:
                if not not_sent(e):
                    raise
                continue
            if (answer.get("error") or {}).get("code") != BUSY:
                return answer
        return self._ask(url, *last, body)

    def _ask(self, url: str, address: str, host: str, body: bytes | None) -> dict[str, Any]:
        headers = {"Content-Type": "application/json", VERSION_HEADER: PROTOCOL_VERSION}
        if self._token and _origin(url) == _origin(self.base_url):   # never to another host
            headers["Authorization"] = f"Bearer {self._token}"
        if address != url:
            headers["Host"] = host
        telemetry.inject(headers)
        req = urllib.request.Request(address, data=body, method="POST" if body else "GET",
                                     headers=headers)
        timeout, until = self.timeout, deadline.get()
        if until is not None:
            timeout = min(timeout, until - time.monotonic())
            if timeout <= 0:
                raise A2AError(INTERNAL_ERROR, f"no time left to call {url}")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                raise A2AAuthError(INTERNAL_ERROR, f"{url} refused the token (HTTP {e.code})") from e
            if e.code == 503:       # busy: the body is a normal JSON-RPC error
                try:
                    return json.loads(e.read().decode("utf-8"))
                except (ValueError, OSError):
                    pass
            raise A2AError(INTERNAL_ERROR, f"cannot reach {url}: {e}") from e
        except (OSError, http.client.HTTPException) as e:
            raise A2AError(INTERNAL_ERROR, f"cannot reach {url}: {e}") from e

    def rpc(self, payload: dict[str, Any]) -> dict[str, Any]:
        url = self.rpc_url or self.base_url + "/"
        return self._request(url, json.dumps(payload).encode("utf-8"))

    def fetch_card(self) -> dict[str, Any]:
        card = self._request(self.base_url + AGENT_CARD_PATH, None)
        url = AgentCard.from_dict(card).url
        # a server bound to all interfaces can't advertise a usable address; keep base_url
        if url.startswith(("http://", "https://")) and urlsplit(url).hostname not in ("0.0.0.0", "::"):
            self.rpc_url = url
        return card


class A2AClient:
    """Talks to one remote agent."""

    _ids = itertools.count(1)

    def __init__(self, transport: Transport, tracer: Any = None, caller: str = "client"):
        self.transport = transport
        self.tracer = tracer
        self.caller = caller
        self._card: AgentCard | None = None

    @property
    def card(self) -> AgentCard:
        if self._card is None:
            self._card = AgentCard.from_dict(self.transport.fetch_card())
        return self._card

    def _call(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        _ = self.card  # discovery first: the card says where to send JSON-RPC calls
        payload = {"jsonrpc": "2.0", "id": next(self._ids), "method": method, "params": params}
        response = self.transport.rpc(payload)
        if "error" in response:
            err = response["error"]
            details = err.get("data") if isinstance(err.get("data"), list) else []
            metadata = next((d.get("metadata") for d in details
                             if isinstance(d, dict) and d.get("metadata")), None)
            raise A2AError(err.get("code", INTERNAL_ERROR), err.get("message", "unknown error"),
                           metadata)
        return response["result"]

    def send_message(self, text: str = "", data: dict[str, Any] | None = None, *,
                     context_id: str | None = None, task_id: str | None = None,
                     message_id: str | None = None, trip_id: str | None = None) -> Task:
        """Send one message. Pass a stable ``message_id`` when the call may be retried:
        the server then returns the original result instead of processing it twice."""
        msg = Message.user(text, data, context_id=context_id, task_id=task_id)
        if message_id:
            msg.message_id = message_id
        if trip_id:
            msg.metadata = {"tripId": trip_id}
        if self.tracer:
            self.tracer.request(self.caller, self.card.name, msg)
        result = self._call("SendMessage", {"message": msg.to_dict()})
        if "task" in result:
            task = Task.from_dict(result["task"])
        elif "message" in result:   # an agent without tasks: its answer is all there is
            answer = Message.from_dict(result["message"])
            task = Task(id=answer.task_id or "", context_id=answer.context_id or context_id or "",
                        status=TaskStatus(state=TaskState.COMPLETED, message=answer),
                        artifacts=[Artifact(name="answer", parts=answer.parts)])
        else:
            raise A2AError(INTERNAL_ERROR, "expected a task or a message in the SendMessage response")
        if self.tracer:
            self.tracer.response(self.card.name, self.caller, task)
        return task

    def ping(self, seconds: float = 2) -> None:
        """Raises A2AError if the agent doesn't answer in time. Does no work there. Also learns
        the agent's card, so that the first real call doesn't have to."""
        token = deadline.set(time.monotonic() + seconds)
        try:
            self._card = AgentCard.from_dict(self.transport.fetch_card())
        finally:
            deadline.reset(token)

    def settle_message(self, message_id: str, *, task_id: str | None = None,
                       context_id: str | None = None) -> tuple[Task, bool]:
        """What became of a message whose reply was lost? Returns its task and whether it was
        processed. If not, the agent has blocked it, so it can't be processed later either."""
        params = {"messageId": message_id, "taskId": task_id, "contextId": context_id}
        result = self._call(SETTLE_METHOD, {k: v for k, v in params.items() if v})
        return Task.from_dict(result["task"]), bool(result["processed"])

    def get_task(self, task_id: str, history_length: int | None = None) -> Task:
        params: dict[str, Any] = {"id": task_id}
        if history_length is not None:
            params["historyLength"] = history_length
        return Task.from_dict(self._call("GetTask", params))

    def list_tasks(self, context_id: str | None = None, **filters: Any) -> list[Task]:
        params: dict[str, Any] = {k: v for k, v in filters.items() if v is not None}
        if context_id:
            params["contextId"] = context_id
        return [Task.from_dict(t) for t in self._call("ListTasks", params)["tasks"]]

    def cancel_task(self, task_id: str) -> Task:
        return Task.from_dict(self._call("CancelTask", {"id": task_id}))
