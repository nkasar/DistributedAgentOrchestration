import json

from travel_a2a.a2a import (PROTOCOL_VERSION, ROLE_AGENT, ROLE_USER, A2AClient, A2AError,
                            A2AServer, AgentCard, AgentSkill, BaseAgent, HttpTransport,
                            InProcessTransport, Message, Part, Task, TaskState)
from travel_a2a.a2a.http import serve_in_background
from travel_a2a.a2a.server import (INVALID_PARAMS, INVALID_REQUEST, METHOD_NOT_FOUND,
                                   PUSH_NOTIFICATION_NOT_SUPPORTED, TASK_NOT_CANCELABLE,
                                   TASK_NOT_FOUND, UNSUPPORTED_OPERATION, VERSION_NOT_SUPPORTED)


class EchoAgent(BaseAgent):
    """Asks for a second message, then completes."""
    card = AgentCard(name="Echo", description="test",
                     skills=[AgentSkill(id="echo", name="Echo", description="echo", tags=["test"])])

    def process(self, task, message, turn):
        turns = sum(1 for m in task.history if m.role == ROLE_USER)
        if message.text == "boom":
            raise RuntimeError("kaboom")
        if turns < 2:
            self.respond(task, f"heard {message.text}, say more", TaskState.INPUT_REQUIRED)
        else:
            self.respond(task, "done", TaskState.COMPLETED)
            self.add_artifact(task, "result", {"turns": turns})


def client():
    return A2AClient(InProcessTransport(A2AServer(EchoAgent())))


def rpc(server, method, params=None, version=PROTOCOL_VERSION, req_id=1):
    return server.handle_rpc({"jsonrpc": "2.0", "id": req_id, "method": method,
                              "params": params or {}}, version)


def user_msg(text, **extra):
    return {"messageId": f"m-{text}", "role": "ROLE_USER", "parts": [{"text": text}], **extra}


def test_message_roundtrip():
    m = Message.user("hello", {"a": 1}, context_id="c1")
    wire = m.to_dict()
    assert wire["role"] == "ROLE_USER"
    assert wire["parts"] == [{"text": "hello"}, {"data": {"a": 1}, "mediaType": "application/json"}]
    back = Message.from_dict(wire)
    assert back.text == "hello" and back.data == {"a": 1} and back.context_id == "c1"


def test_v1_wire_format_has_no_kind_and_uses_enum_names():
    server = A2AServer(EchoAgent())
    resp = rpc(server, "SendMessage", {"message": user_msg("hi")})
    task = resp["result"]["task"]                       # SendMessageResponse wraps the task
    assert "kind" not in json.dumps(resp)
    assert task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    assert task["status"]["message"]["role"] == "ROLE_AGENT"
    assert task["status"]["timestamp"].endswith("Z")
    got = rpc(server, "GetTask", {"id": task["id"], "historyLength": 1})["result"]
    assert got["id"] == task["id"] and len(got["history"]) == 1   # bare Task, trimmed


def test_part_validation():
    assert Part.from_dict({"url": "https://x/y.png", "mediaType": "image/png"}).kind == "url"
    for bad in ({}, {"text": "a", "data": {}}, {"kind": "text", "text": "a"} | {"data": 1}):
        try:
            Part.from_dict(bad)
            raise AssertionError(f"accepted {bad}")
        except ValueError:
            pass
    server = A2AServer(EchoAgent())
    legacy = {"messageId": "x", "role": "user", "parts": [{"kind": "text", "text": "hi"}]}
    assert rpc(server, "SendMessage", {"message": legacy})["error"]["code"] == INVALID_PARAMS


def test_agent_card_is_v1():
    card = EchoAgent.card.to_dict()
    assert {"name", "description", "supportedInterfaces", "version", "capabilities",
            "defaultInputModes", "defaultOutputModes", "skills"} <= card.keys()
    assert card["supportedInterfaces"][0]["protocolBinding"] == "JSONRPC"
    assert card["supportedInterfaces"][0]["protocolVersion"] == "1.0"
    assert card["defaultInputModes"] == ["text/plain", "application/json"]
    assert card["skills"][0]["tags"] == ["test"]
    assert "url" not in card and "kind" not in card
    assert AgentCard.from_dict(card).url == EchoAgent.card.url


def test_legacy_state_names_still_load():
    assert TaskState("input-required") is TaskState.INPUT_REQUIRED
    assert TaskState("TASK_STATE_COMPLETED") is TaskState.COMPLETED
    assert TaskState.REJECTED.is_terminal and not TaskState.AUTH_REQUIRED.is_terminal


def test_multi_turn_task_continues_with_same_id():
    c = client()
    t1 = c.send_message("hi")
    assert t1.state == TaskState.INPUT_REQUIRED
    t2 = c.send_message("more", task_id=t1.id)
    assert t2.id == t1.id and t2.context_id == t1.context_id
    assert t2.state == TaskState.COMPLETED
    assert t2.artifacts[0].data == {"turns": 2}
    assert [m.role for m in t2.history] == [ROLE_USER, ROLE_AGENT, ROLE_USER, ROLE_AGENT]
    assert Task.from_dict(t2.to_dict()).to_dict() == t2.to_dict()


def test_terminal_task_cannot_continue_but_context_can_be_reused():
    c = client()
    t = c.send_message("a")
    t = c.send_message("b", task_id=t.id)
    try:
        c.send_message("c", task_id=t.id)
        raise AssertionError("expected error")
    except A2AError as e:
        assert e.code == UNSUPPORTED_OPERATION
        assert e.metadata["state"] == "TASK_STATE_COMPLETED"   # from the ErrorInfo details
    t_new = c.send_message("again", context_id=t.context_id)
    assert t_new.id != t.id and t_new.context_id == t.context_id


def test_errors_and_cancel():
    server = A2AServer(EchoAgent())
    assert server.handle_rpc({"foo": 1}, "1.0")["error"]["code"] == INVALID_REQUEST
    assert rpc(server, "nope")["error"]["code"] == METHOD_NOT_FOUND
    assert rpc(server, "message/send")["error"]["code"] == METHOD_NOT_FOUND   # pre-1.0 name
    err = rpc(server, "GetTask", {"id": "missing"})["error"]
    assert err["code"] == TASK_NOT_FOUND
    assert err["data"][0]["@type"] == "type.googleapis.com/google.rpc.ErrorInfo"
    assert err["data"][0]["reason"] == "TASK_NOT_FOUND"
    assert rpc(server, "CreateTaskPushNotificationConfig")["error"]["code"] \
        == PUSH_NOTIFICATION_NOT_SUPPORTED
    assert rpc(server, "SendStreamingMessage")["error"]["code"] == UNSUPPORTED_OPERATION
    c = A2AClient(InProcessTransport(server))
    t = c.send_message("hi")
    assert c.cancel_task(t.id).state == TaskState.CANCELED
    assert c.get_task(t.id).state == TaskState.CANCELED
    try:
        c.cancel_task(t.id)
        raise AssertionError("expected error")
    except A2AError as e:
        assert e.code == TASK_NOT_CANCELABLE


def test_version_negotiation():
    server = A2AServer(EchoAgent())
    for bad in (None, "", "0.3", "2.0"):
        err = rpc(server, "GetTask", {"id": "x"}, version=bad)["error"]
        assert err["code"] == VERSION_NOT_SUPPORTED
        assert err["data"][0]["metadata"]["supportedVersions"] == "1.0"
    assert rpc(server, "GetTask", {"id": "x"}, version="1.0.2")["error"]["code"] == TASK_NOT_FOUND


def test_list_tasks_filters_and_pages():
    server = A2AServer(EchoAgent())
    c = A2AClient(InProcessTransport(server))
    a = c.send_message("one", context_id="ctx-a")
    c.send_message("two", task_id=a.id)                 # completed
    c.send_message("three", context_id="ctx-a")         # input-required
    c.send_message("four", context_id="ctx-b")
    assert len(c.list_tasks("ctx-a")) == 2
    done = rpc(server, "ListTasks", {"contextId": "ctx-a", "status": "TASK_STATE_COMPLETED"})
    assert [t["id"] for t in done["result"]["tasks"]] == [a.id]
    assert "artifacts" not in done["result"]["tasks"][0]          # includeArtifacts defaults false
    page = rpc(server, "ListTasks", {"pageSize": 2})["result"]
    assert page["totalSize"] == 3 and page["pageSize"] == 2 and len(page["tasks"]) == 2
    rest = rpc(server, "ListTasks", {"pageSize": 2, "pageToken": page["nextPageToken"]})["result"]
    assert len(rest["tasks"]) == 1 and rest["nextPageToken"] == ""
    assert rpc(server, "ListTasks", {"pageSize": 500})["error"]["code"] == INVALID_PARAMS


def test_http_binding_sends_version_header_and_uses_card_interface():
    server = A2AServer(EchoAgent())
    httpd = serve_in_background(server)
    try:
        base = f"http://127.0.0.1:{httpd.server_address[1]}"
        c = A2AClient(HttpTransport(base))
        t = c.send_message("hi")
        assert t.state == TaskState.INPUT_REQUIRED
        assert c.transport.rpc_url == base + "/"
        import urllib.request
        req = urllib.request.Request(base + "/", method="POST",
                                     data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "GetTask",
                                                      "params": {"id": t.id}}).encode())
        with urllib.request.urlopen(req) as resp:        # no A2A-Version header -> 0.3
            assert json.load(resp)["error"]["code"] == VERSION_NOT_SUPPORTED
        with urllib.request.urlopen(urllib.request.Request(
                base + "/?A2A-Version=1.0", method="POST", data=req.data)) as resp:
            assert json.load(resp)["result"]["id"] == t.id
    finally:
        httpd.shutdown()


def test_duplicate_message_id_is_not_processed_twice():
    c = client()
    t1 = c.send_message("hi", message_id="m-1")
    again = c.send_message("hi", message_id="m-1")       # e.g. a retried activity
    assert again.id == t1.id and len(again.history) == 2   # still one user turn
    t2 = c.send_message("more", task_id=t1.id, message_id="m-2")
    t2_retry = c.send_message("more", task_id=t1.id, message_id="m-2")
    assert t2.state == t2_retry.state == TaskState.COMPLETED
    assert len(t2_retry.history) == 4


def test_agent_exception_marks_task_failed():
    t = client().send_message("boom")
    assert t.state == TaskState.FAILED and "kaboom" in t.reply_text
