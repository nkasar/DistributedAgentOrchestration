"""A2A v1.0 wire models.

These follow the core objects of the Agent2Agent (A2A) protocol v1.0
(https://a2a-protocol.org, normative source ``specification/a2a.proto``):
AgentCard, Message, Part, Task, TaskStatus and Artifact. They serialise to and
from the protocol's JSON form: lowerCamelCase field names, enum values such as
``TASK_STATE_INPUT_REQUIRED`` and ``ROLE_USER``, and no ``kind`` discriminator
(a Part is told apart by which of ``text`` / ``data`` / ``raw`` / ``url`` it holds).
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

PROTOCOL_VERSION = "1.0"          # value of AgentInterface.protocolVersion / A2A-Version
PROTOCOL_BINDING = "JSONRPC"

ROLE_USER = "ROLE_USER"           # the caller
ROLE_AGENT = "ROLE_AGENT"         # the agent answering
_ROLES = (ROLE_USER, ROLE_AGENT)

TEXT_PLAIN = "text/plain"
APPLICATION_JSON = "application/json"


def new_id() -> str:
    return uuid.uuid4().hex[:12]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class TaskState(str, Enum):
    SUBMITTED = "TASK_STATE_SUBMITTED"
    WORKING = "TASK_STATE_WORKING"
    INPUT_REQUIRED = "TASK_STATE_INPUT_REQUIRED"
    AUTH_REQUIRED = "TASK_STATE_AUTH_REQUIRED"
    COMPLETED = "TASK_STATE_COMPLETED"
    FAILED = "TASK_STATE_FAILED"
    CANCELED = "TASK_STATE_CANCELED"
    REJECTED = "TASK_STATE_REJECTED"

    @classmethod
    def _missing_(cls, value: object) -> "TaskState | None":
        # Accept the pre-1.0 lowercase names ("input-required") so state saved by
        # older versions of this sample (e.g. in Temporal history) still loads.
        if isinstance(value, str):
            name = value.strip().upper().replace("-", "_")
            if name.startswith("TASK_STATE_"):
                name = name[len("TASK_STATE_"):]
            return cls.__members__.get(name)
        return None

    @property
    def is_terminal(self) -> bool:
        return self in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED,
                        TaskState.REJECTED)

    @property
    def label(self) -> str:
        """Short form for logs: ``input-required``."""
        return self.name.lower().replace("_", "-")


# --------------------------------------------------------------------------- parts
@dataclass
class Part:
    """Exactly one of ``text``, ``data``, ``raw`` (base64) or ``url`` is set."""

    text: str | None = None
    data: Any = None
    raw: str | None = None
    url: str | None = None
    media_type: str | None = None
    filename: str | None = None
    metadata: dict[str, Any] | None = None

    @staticmethod
    def of_text(text: str) -> "Part":
        return Part(text=text)

    @staticmethod
    def of_data(data: Any) -> "Part":
        return Part(data=data, media_type=APPLICATION_JSON)

    @property
    def kind(self) -> str:
        """Which content field is set (a convenience, not sent on the wire)."""
        for name in ("text", "data", "raw", "url"):
            if getattr(self, name) is not None:
                return name
        return "empty"

    def to_dict(self) -> dict[str, Any]:
        kind = self.kind
        if kind == "empty":
            raise ValueError("a Part needs one of text, data, raw or url")
        d: dict[str, Any] = {kind: getattr(self, kind)}
        if self.media_type:
            d["mediaType"] = self.media_type
        if self.filename:
            d["filename"] = self.filename
        if self.metadata:
            d["metadata"] = self.metadata
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "Part":
        if not isinstance(d, dict):
            raise ValueError("a part must be an object")
        present = [k for k in ("text", "data", "raw", "url") if k in d]
        if len(present) != 1:
            raise ValueError("a part must contain exactly one of text, data, raw or url")
        key = present[0]
        value = d[key]
        if key != "data" and not isinstance(value, str):
            raise ValueError(f"part.{key} must be a string")
        return Part(**{key: value}, media_type=d.get("mediaType"),
                    filename=d.get("filename"), metadata=d.get("metadata"))


def _merged_data(parts: list[Part]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for p in parts:
        if isinstance(p.data, dict):
            merged.update(p.data)
    return merged


# ------------------------------------------------------------------------ messages
@dataclass
class Message:
    role: str  # ROLE_USER | ROLE_AGENT
    parts: list[Part]
    message_id: str = field(default_factory=new_id)
    context_id: str | None = None
    task_id: str | None = None
    metadata: dict[str, Any] | None = None

    @staticmethod
    def user(text: str = "", data: dict[str, Any] | None = None, *,
             context_id: str | None = None, task_id: str | None = None) -> "Message":
        parts: list[Part] = []
        if text:
            parts.append(Part.of_text(text))
        if data:
            parts.append(Part.of_data(data))
        return Message(role=ROLE_USER, parts=parts, context_id=context_id, task_id=task_id)

    @property
    def text(self) -> str:
        return "\n".join(p.text for p in self.parts if p.text is not None).strip()

    @property
    def data(self) -> dict[str, Any]:
        return _merged_data(self.parts)

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "messageId": self.message_id,
            "role": self.role,
            "parts": [p.to_dict() for p in self.parts],
        }
        if self.context_id:
            d["contextId"] = self.context_id
        if self.task_id:
            d["taskId"] = self.task_id
        if self.metadata:
            d["metadata"] = self.metadata
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "Message":
        if not isinstance(d, dict):
            raise ValueError("message must be an object")
        if d.get("role") not in _ROLES:
            raise ValueError("message.role must be ROLE_USER or ROLE_AGENT")
        if not d.get("messageId"):
            raise ValueError("message.messageId is required")
        parts = d.get("parts")
        if not isinstance(parts, list) or not parts:
            raise ValueError("message.parts must be a non-empty list")
        return Message(
            role=d["role"],
            parts=[Part.from_dict(p) for p in parts],
            message_id=str(d["messageId"]),
            context_id=d.get("contextId"),
            task_id=d.get("taskId"),
            metadata=d.get("metadata"),
        )


# --------------------------------------------------------------------------- tasks
@dataclass
class Artifact:
    name: str
    parts: list[Part]
    artifact_id: str = field(default_factory=new_id)
    description: str | None = None

    @property
    def data(self) -> dict[str, Any]:
        return _merged_data(self.parts)

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {"artifactId": self.artifact_id, "name": self.name,
                             "parts": [p.to_dict() for p in self.parts]}
        if self.description:
            d["description"] = self.description
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "Artifact":
        return Artifact(name=d.get("name", ""), artifact_id=d.get("artifactId") or new_id(),
                        description=d.get("description"),
                        parts=[Part.from_dict(p) for p in d.get("parts", [])])


@dataclass
class TaskStatus:
    state: TaskState
    message: Message | None = None
    timestamp: str = field(default_factory=now_iso)

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {"state": self.state.value, "timestamp": self.timestamp}
        if self.message:
            d["message"] = self.message.to_dict()
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "TaskStatus":
        msg = d.get("message")
        return TaskStatus(state=TaskState(d["state"]),
                          message=Message.from_dict(msg) if msg else None,
                          timestamp=d.get("timestamp") or now_iso())


@dataclass
class Task:
    id: str
    context_id: str
    status: TaskStatus
    history: list[Message] = field(default_factory=list)
    artifacts: list[Artifact] = field(default_factory=list)

    @property
    def state(self) -> TaskState:
        return self.status.state

    @property
    def reply_text(self) -> str:
        """Text of the agent's latest status message (its question or answer)."""
        return self.status.message.text if self.status.message else ""

    def to_dict(self, history_length: int | None = None,
                include_artifacts: bool = True) -> dict[str, Any]:
        history = self.history
        if history_length is not None:
            history = history[-history_length:] if history_length > 0 else []
        d: dict[str, Any] = {
            "id": self.id,
            "contextId": self.context_id,
            "status": self.status.to_dict(),
            "history": [m.to_dict() for m in history],
        }
        if include_artifacts:
            d["artifacts"] = [a.to_dict() for a in self.artifacts]
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "Task":
        return Task(
            id=d["id"],
            context_id=d.get("contextId", ""),
            status=TaskStatus.from_dict(d["status"]),
            history=[Message.from_dict(m) for m in d.get("history", [])],
            artifacts=[Artifact.from_dict(a) for a in d.get("artifacts", [])],
        )


# ---------------------------------------------------------------------- agent card
@dataclass
class AgentSkill:
    id: str
    name: str
    description: str
    tags: list[str] = field(default_factory=list)
    examples: list[str] = field(default_factory=list)
    input_modes: list[str] | None = None
    output_modes: list[str] | None = None

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {"id": self.id, "name": self.name, "description": self.description,
                             "tags": list(self.tags) or [self.id]}
        if self.examples:
            d["examples"] = list(self.examples)
        if self.input_modes:
            d["inputModes"] = list(self.input_modes)
        if self.output_modes:
            d["outputModes"] = list(self.output_modes)
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "AgentSkill":
        return AgentSkill(id=d["id"], name=d["name"], description=d.get("description", ""),
                          tags=list(d.get("tags", [])), examples=list(d.get("examples", [])),
                          input_modes=d.get("inputModes"), output_modes=d.get("outputModes"))


SETTLE_EXTENSION = {
    "uri": "urn:travel-a2a:settle-message:v1", "required": False,
    "description": "SettleMessage {messageId, taskId?, contextId?} tells what became of a message "
                   "whose reply was lost, and blocks it if it was never processed.",
}


@dataclass
class AgentCard:
    name: str
    description: str
    skills: list[AgentSkill]
    url: str = "inproc://"            # JSON-RPC endpoint, published in supportedInterfaces
    version: str = "1.0.0"            # version of the agent itself (not the protocol)
    provider: dict[str, str] | None = None
    documentation_url: str | None = None
    bearer_auth: bool = False         # calls need an Authorization: Bearer token
    settles: bool = True              # has SETTLE_EXTENSION; many agents of others don't

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "version": self.version,
            "supportedInterfaces": [{
                "url": self.url,
                "protocolBinding": PROTOCOL_BINDING,
                "protocolVersion": PROTOCOL_VERSION,
            }],
            "capabilities": {"streaming": False, "pushNotifications": False,
                             "extendedAgentCard": False,
                             "extensions": [SETTLE_EXTENSION] if self.settles else []},
            "defaultInputModes": [TEXT_PLAIN, APPLICATION_JSON],
            "defaultOutputModes": [TEXT_PLAIN, APPLICATION_JSON],
            "skills": [s.to_dict() for s in self.skills],
        }
        if self.provider:
            d["provider"] = dict(self.provider)
        if self.documentation_url:
            d["documentationUrl"] = self.documentation_url
        if self.bearer_auth:
            d["securitySchemes"] = {"bearer": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}}
            d["securityRequirements"] = [{"schemes": {"bearer": {"list": []}}}]
        return d

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "AgentCard":
        interfaces = d.get("supportedInterfaces") or []
        jsonrpc = [i for i in interfaces if i.get("protocolBinding") == PROTOCOL_BINDING]
        chosen = (jsonrpc or interfaces or [{}])[0]   # first entry is the preferred one
        return AgentCard(name=d["name"], description=d.get("description", ""),
                         url=chosen.get("url", ""), version=d.get("version", "1.0.0"),
                         provider=d.get("provider"), documentation_url=d.get("documentationUrl"),
                         bearer_auth="bearer" in (d.get("securitySchemes") or {}),
                         settles=any(e.get("uri") == SETTLE_EXTENSION["uri"] for e in
                                     (d.get("capabilities") or {}).get("extensions") or []),
                         skills=[AgentSkill.from_dict(s) for s in d.get("skills", [])])
