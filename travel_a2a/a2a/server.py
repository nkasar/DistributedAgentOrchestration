"""A2A server side: BaseAgent contract and JSON-RPC 2.0 dispatcher (A2A v1.0).

The server keeps no state in the process: see ``travel_a2a/storage``."""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Callable

from .. import telemetry
from ..auth import CANCEL, LOCAL, Caller
from ..storage.base import ConversationBusy, Storage, StorageError
from .models import (PROTOCOL_VERSION, ROLE_AGENT, AgentCard, Artifact, Message, Part, Task,
                     TaskState, TaskStatus, new_id, now_iso)

if TYPE_CHECKING:
    from ..storage.base import Turn

log = logging.getLogger(__name__)

# Standard JSON-RPC error codes
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
# A2A-specific error codes (A2A v1.0, section 5.4)
TASK_NOT_FOUND = -32001                      # TaskNotFoundError
TASK_NOT_CANCELABLE = -32002                 # TaskNotCancelableError
PUSH_NOTIFICATION_NOT_SUPPORTED = -32003     # PushNotificationNotSupportedError
UNSUPPORTED_OPERATION = -32004               # UnsupportedOperationError
CONTENT_TYPE_NOT_SUPPORTED = -32005          # ContentTypeNotSupportedError
EXTENDED_AGENT_CARD_NOT_CONFIGURED = -32007  # ExtendedAgentCardNotConfiguredError
VERSION_NOT_SUPPORTED = -32009               # VersionNotSupportedError

_REASONS = {
    TASK_NOT_FOUND: "TASK_NOT_FOUND",
    TASK_NOT_CANCELABLE: "TASK_NOT_CANCELABLE",
    PUSH_NOTIFICATION_NOT_SUPPORTED: "PUSH_NOTIFICATION_NOT_SUPPORTED",
    UNSUPPORTED_OPERATION: "UNSUPPORTED_OPERATION",
    CONTENT_TYPE_NOT_SUPPORTED: "CONTENT_TYPE_NOT_SUPPORTED",
    EXTENDED_AGENT_CARD_NOT_CONFIGURED: "EXTENDED_AGENT_CARD_NOT_CONFIGURED",
    VERSION_NOT_SUPPORTED: "VERSION_NOT_SUPPORTED",
}

BUSY = -32050                               # ours: nothing was done, try again later
SETTLE_METHOD = "SettleMessage"             # our extension, declared in the Agent Card
SUPPORTED_VERSIONS = (PROTOCOL_VERSION,)
DEFAULT_VERSION = "0.3"        # what an empty / missing A2A-Version header means
MAX_PAGE_SIZE, DEFAULT_PAGE_SIZE = 100, 50

# Methods defined by A2A v1.0 that this sample does not implement.
_NOT_IMPLEMENTED = {
    "SendStreamingMessage": UNSUPPORTED_OPERATION,
    "SubscribeToTask": UNSUPPORTED_OPERATION,
    "CreateTaskPushNotificationConfig": PUSH_NOTIFICATION_NOT_SUPPORTED,
    "GetTaskPushNotificationConfig": PUSH_NOTIFICATION_NOT_SUPPORTED,
    "ListTaskPushNotificationConfigs": PUSH_NOTIFICATION_NOT_SUPPORTED,
    "DeleteTaskPushNotificationConfig": PUSH_NOTIFICATION_NOT_SUPPORTED,
    "GetExtendedAgentCard": EXTENDED_AGENT_CARD_NOT_CONFIGURED,
}


class A2AError(Exception):
    def __init__(self, code: int, message: str, metadata: dict[str, str] | None = None):
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message
        self.metadata = metadata or {}

    def to_dict(self) -> dict[str, Any]:
        err: dict[str, Any] = {"code": self.code, "message": self.message}
        reason = _REASONS.get(self.code)
        if reason:  # A2A errors carry google.rpc.ErrorInfo details
            err["data"] = [{
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
                "metadata": {**self.metadata, "timestamp": now_iso()},
            }]
        return err


def version_supported(version: str | None) -> bool:
    """``A2A-Version`` is Major.Minor; patch numbers are ignored."""
    value = (version or "").strip() or DEFAULT_VERSION
    major_minor = ".".join(value.split(".")[:2])
    return major_minor in SUPPORTED_VERSIONS


class BaseAgent(ABC):
    """Contract every A2A agent implements."""

    card: AgentCard
    storage: Storage | None = None      # where the server keeps this agent's state (None: memory)

    @abstractmethod
    def process(self, task: Task, message: Message, turn: Turn) -> None:
        """Handle one incoming message and update ``task`` (status / artifacts).

        Keep conversation state in ``turn.session(key)``, never on the agent: the next
        message may reach another process. ``process`` runs again from the start if the
        process dies, so any outside action needs an idempotency key."""

    def on_cancel(self, task: Task) -> None:
        """Undo outside actions of a task that is being canceled or has failed."""

    def on_settle(self, task: Task, turn: Turn) -> bool:
        """An attempt at a message may have died halfway. If it left an outside action behind,
        finish the turn from that and return True."""
        return False

    # ---- helpers for subclasses
    @staticmethod
    def respond(task: Task, text: str, state: TaskState,
                data: dict[str, Any] | None = None) -> None:
        parts = [Part.of_text(text)]
        if data:
            parts.append(Part.of_data(data))
        reply = Message(role=ROLE_AGENT, parts=parts, context_id=task.context_id,
                        task_id=task.id)
        task.history.append(reply)
        task.status = TaskStatus(state=state, message=reply)

    @staticmethod
    def add_artifact(task: Task, name: str, data: dict[str, Any], text: str = "") -> None:
        parts = [Part.of_data(data)]
        if text:
            parts.insert(0, Part.of_text(text))
        task.artifacts.append(Artifact(name=name, parts=parts))


def _optional_int(params: dict[str, Any], key: str) -> int | None:
    value = params.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise A2AError(INVALID_PARAMS, f"{key} must be a non-negative integer")
    return value


class A2AServer:
    """Transport-agnostic JSON-RPC 2.0 endpoint wrapping one agent."""

    def __init__(self, agent: BaseAgent, storage: Storage | None = None):
        from ..storage.memory import MemoryStorage
        self.agent = agent
        self.storage = storage or agent.storage or MemoryStorage()

    @property
    def card(self) -> AgentCard:
        return self.agent.card

    @property
    def storage_works(self) -> Callable[[], bool] | None:
        """Asks whether the store can be reached. None: it is in this process, so always."""
        return getattr(self.storage, "works", None)

    # ------------------------------------------------------------------ dispatch
    def handle_rpc(self, request: Any, a2a_version: str | None = None, *,
                   caller: Caller = LOCAL) -> dict[str, Any]:
        """Handle one JSON-RPC request. ``a2a_version`` is the A2A-Version header value;
        ``caller`` is who the transport authenticated."""
        req_id = request.get("id") if isinstance(request, dict) else None
        try:
            if not isinstance(request, dict) or request.get("jsonrpc") != "2.0" \
                    or not isinstance(request.get("method"), str):
                raise A2AError(INVALID_REQUEST, "not a JSON-RPC 2.0 request")
            if not version_supported(a2a_version):
                raise A2AError(VERSION_NOT_SUPPORTED,
                               f"A2A version {a2a_version or DEFAULT_VERSION!r} is not supported",
                               {"supportedVersions": ",".join(SUPPORTED_VERSIONS)})
            params = request.get("params") or {}
            if not isinstance(params, dict):
                raise A2AError(INVALID_PARAMS, "params must be an object")
            method = request["method"]
            if method == "SendMessage":
                result = self._send_message(params, caller)
            elif method == "GetTask":
                result = self._get_task(params).to_dict(_optional_int(params, "historyLength"))
            elif method == "ListTasks":
                result = self._list_tasks(params)
            elif method == "CancelTask":
                result = self._cancel(params, caller)
            elif method == SETTLE_METHOD and self.card.settles:
                result = self._settle(params, caller)
            elif method in _NOT_IMPLEMENTED:
                raise A2AError(_NOT_IMPLEMENTED[method], f"{method} is not supported by this agent")
            else:
                raise A2AError(METHOD_NOT_FOUND, f"method not found: {method}")
            return {"jsonrpc": "2.0", "id": req_id, "result": result}
        except A2AError as e:
            return {"jsonrpc": "2.0", "id": req_id, "error": e.to_dict()}
        except ConversationBusy as e:
            return {"jsonrpc": "2.0", "id": req_id, "error": A2AError(BUSY, str(e)).to_dict()}
        except StorageError as e:  # nothing was committed; the caller can safely retry
            log.warning("agent %s: %s", self.card.name, e)
            error = A2AError(INTERNAL_ERROR, f"temporarily unavailable, please retry: {e}")
            return {"jsonrpc": "2.0", "id": req_id, "error": error.to_dict()}

    # ------------------------------------------------------------------- methods
    def _get_task(self, params: dict[str, Any]) -> Task:
        task_id = str(params.get("id", ""))
        return self._found(self.storage.get_task(task_id), task_id)

    @staticmethod
    def _found(task: Task | None, task_id: str) -> Task:
        if task is None:
            raise A2AError(TASK_NOT_FOUND, f"task not found: {task_id}", {"taskId": task_id})
        return task

    def _send_message(self, params: dict[str, Any], caller: Caller) -> dict[str, Any]:
        """SendMessage: always blocking here; the result is ``{"task": Task}``."""
        try:
            message = Message.from_dict(params["message"])
        except (KeyError, ValueError, TypeError) as e:
            raise A2AError(INVALID_PARAMS, f"invalid message: {e}") from e
        config = params.get("configuration") or {}
        if not isinstance(config, dict):
            raise A2AError(INVALID_PARAMS, "configuration must be an object")
        if config.get("taskPushNotificationConfig"):
            raise A2AError(PUSH_NOTIFICATION_NOT_SUPPORTED, "push notifications are not supported")
        history_length = _optional_int(config, "historyLength")

        # A retry carries the same messageId: it continues the task it was claimed for.
        task_id = self.storage.find_message(message.message_id) or message.task_id
        if task_id:
            task = self._get_task({"id": task_id})
        else:  # start a new task (optionally inside an existing context)
            task = Task(id=new_id(), context_id=message.context_id or new_id(),
                        status=TaskStatus(state=TaskState.SUBMITTED))
            task_id = self.storage.claim(message.message_id, task)
            if task_id != task.id:      # the same message arrived twice at the same time
                task = self._get_task({"id": task_id})

        with self.storage.turn(task.context_id) as turn:
            turn.caller = caller
            # read again: another request may have changed the task while we waited
            task = self._found(turn.task(task_id), task_id)
            if turn.processed(message.message_id):  # already done: return the result
                return {"task": task.to_dict(history_length)}
            if task.state.is_terminal:
                raise A2AError(UNSUPPORTED_OPERATION,
                               f"task {task.id} is {task.state.value} and cannot accept "
                               f"further messages; start a new task",
                               {"taskId": task.id, "state": task.state.value})
            if message.context_id and message.context_id != task.context_id:
                raise A2AError(INVALID_PARAMS, "contextId does not match the task's context")
            message.context_id, message.task_id = task.context_id, task.id

            task.history.append(message)
            task.status = TaskStatus(state=TaskState.WORKING)
            try:
                with telemetry.span(f"{self.card.name}: turn", task_id=task.id,
                                    caller=caller.name) as span:
                    self.agent.process(task, message, turn)
                    usage = (task.status.message.metadata or {}).get("usage") \
                        if task.status.message else None
                    span.set(state=task.state.value, **(usage or {}))
            except StorageError:
                raise                   # not the agent's fault: let the caller retry
            except Exception as e:  # agent bugs must not kill the server
                log.exception("agent %s failed", self.card.name)
                self._undo_failed_turn(task)
                BaseAgent.respond(task, f"Sorry, I hit an internal error: {e}", TaskState.FAILED)
            if task.state == TaskState.WORKING:  # agent forgot to set a final state
                BaseAgent.respond(task, "Done.", TaskState.COMPLETED)
            turn.commit(task, message.message_id)
            return {"task": task.to_dict(history_length)}

    def _undo_failed_turn(self, task: Task) -> None:
        """A failed task must not leave a booking behind. If the undo fails too, nothing is
        saved and the caller gets an error to retry; the retry then finds the booking."""
        try:
            self.agent.on_cancel(task)
        except StorageError:
            raise
        except Exception as e:
            log.exception("agent %s could not undo a failed turn", self.card.name)
            raise A2AError(INTERNAL_ERROR, "the request failed halfway, please retry") from e

    def _settle(self, params: dict[str, Any], caller: Caller) -> dict[str, Any]:
        """SettleMessage (an extension): what became of a message whose reply was lost?

        If it was processed, the result is its task. If not, it is blocked, so that a late
        copy of it can't do anything either. Either way the caller knows for certain."""
        if not caller.may(CANCEL):
            raise A2AError(UNSUPPORTED_OPERATION, f"{caller.name} is not allowed to settle messages")
        message_id = params.get("messageId")
        if not isinstance(message_id, str) or not message_id:
            raise A2AError(INVALID_PARAMS, "messageId is required")
        task_id = self.storage.find_message(message_id) or params.get("taskId")
        if not task_id:     # never arrived: claim it, so that a late copy finds a closed task
            task = Task(id=new_id(), context_id=str(params.get("contextId") or new_id()),
                        status=TaskStatus(state=TaskState.SUBMITTED))
            task_id = self.storage.claim(message_id, task)
        task = self._get_task({"id": task_id})
        with self.storage.turn(task.context_id) as turn:    # waits for a turn that still runs
            task = self._found(turn.task(task.id), task.id)
            processed = turn.processed(message_id)
            if not processed:
                processed = self.agent.on_settle(task, turn)
                if not processed and task.state == TaskState.SUBMITTED:
                    BaseAgent.respond(task, "This request was withdrawn.", TaskState.CANCELED)
                turn.commit(task, message_id)
            return {"task": task.to_dict(), "processed": processed}

    def _list_tasks(self, params: dict[str, Any]) -> dict[str, Any]:
        page_size = _optional_int(params, "pageSize")
        page_size = DEFAULT_PAGE_SIZE if page_size is None else page_size
        if not 1 <= page_size <= MAX_PAGE_SIZE:
            raise A2AError(INVALID_PARAMS, f"pageSize must be between 1 and {MAX_PAGE_SIZE}")
        history_length = _optional_int(params, "historyLength")
        try:
            state = TaskState(params["status"]) if params.get("status") else None
            offset = int(params.get("pageToken") or 0)
        except ValueError as e:
            raise A2AError(INVALID_PARAMS, f"invalid filter: {e}") from e
        after = params.get("statusTimestampAfter")

        # simple rather than fast: reads every task of the agent (or context) and filters here
        tasks = [t for t in self.storage.list_tasks(params.get("contextId") or None)
                 if (state is None or t.state == state)
                 and (not after or t.status.timestamp >= after)]
        tasks.sort(key=lambda t: t.status.timestamp, reverse=True)   # newest status first
        page = tasks[offset:offset + page_size]
        next_offset = offset + len(page)
        return {
            "tasks": [t.to_dict(history_length, include_artifacts=bool(params.get("includeArtifacts")))
                      for t in page],
            "nextPageToken": str(next_offset) if next_offset < len(tasks) else "",
            "pageSize": page_size,
            "totalSize": len(tasks),
        }

    def _cancel(self, params: dict[str, Any], caller: Caller) -> dict[str, Any]:
        if not caller.may(CANCEL):
            raise A2AError(UNSUPPORTED_OPERATION, f"{caller.name} is not allowed to cancel tasks")
        task = self._get_task(params)
        with self.storage.turn(task.context_id) as turn:
            task = self._found(turn.task(task.id), task.id)
            if task.state.is_terminal:
                raise A2AError(TASK_NOT_CANCELABLE,
                               f"task {task.id} is already {task.state.value}",
                               {"taskId": task.id, "state": task.state.value})
            self.agent.on_cancel(task)
            BaseAgent.respond(task, "Task canceled.", TaskState.CANCELED)
            turn.commit(task)
            return task.to_dict()
