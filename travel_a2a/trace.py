"""Pretty-prints agent-to-agent traffic so you can watch the protocol."""
from __future__ import annotations

import json
import os
import sys
import textwrap

from .a2a.models import Message, Task

COLORS = {"req": "\033[36m", "resp": "\033[33m", "dim": "\033[2m", "reset": "\033[0m"}


class Tracer:
    def __init__(self, enabled: bool = True, color: bool = True, stream=None):
        self.enabled = enabled
        self.stream = stream or sys.stdout
        self.color = color and hasattr(self.stream, "isatty") and self.stream.isatty()
        if self.color and os.name == "nt":
            os.system("")  # enables ANSI escape handling in Windows consoles

    def _c(self, key: str, s: str) -> str:
        return f"{COLORS[key]}{s}{COLORS['reset']}" if self.color else s

    def _emit(self, key: str, header: str, body: str) -> None:
        if not self.enabled:
            return
        indent = "      | "
        text = textwrap.indent(body, indent) if body else ""
        print(self._c(key, f"    {header}"), file=self.stream)
        if text:
            print(self._c("dim", text), file=self.stream)

    def request(self, src: str, dst: str, msg: Message) -> None:
        tid = msg.task_id or "new task"
        body = msg.text
        if msg.data:
            body += ("\n" if body else "") + "data: " + json.dumps(msg.data)
        self._emit("req", f"--> A2A SendMessage  {src} -> {dst}  [{tid}]", body)

    def response(self, src: str, dst: str, task: Task) -> None:
        body = task.reply_text
        for art in task.artifacts:
            body += f"\nartifact '{art.name}': " + json.dumps(art.data)
        self._emit("resp", f"<-- A2A task {task.id}  {src} -> {dst}  state={task.state.value}", body)


NULL_TRACER = Tracer(enabled=False)
