from __future__ import annotations

from typing import get_args

import pytest
from pydantic import TypeAdapter, ValidationError

from aidlc.contracts import (
    DELTA_MAX_CHARS,
    EVENT_PAYLOADS,
    Ack,
    ApplySettings,
    Delta,
    Directives,
    DirectiveSet,
    EventType,
    Hello,
    IngestFrame,
    Interrupt,
    LiveSettings,
    RequestResolved,
    RunnerFrame,
    UserMessage,
)
from aidlc.live_protocol import (
    DENIAL_STATUS,
    AnswerRequest,
    ClientFrame,
    CommandFrame,
    Configure,
    DenialCode,
    InterruptTurn,
    Receipt,
    Send,
    ServerFrame,
    Subscribe,
)

CLIENT = TypeAdapter(ClientFrame)
SERVER = TypeAdapter(ServerFrame)


def test_a_client_speaks_four_frames_and_six_commands():
    frames = [
        {"type": "auth", "ticket": "t"},
        {"type": "subscribe", "after": None, "client_id": "tab-1"},
        {"type": "command", "id": "01K", "cmd": {"kind": "send", "text": "Add refunds", "dispatch": "steer"}},
        {"type": "command", "id": "01L", "cmd": {"kind": "answer", "request_id": "r-1", "decision": "allow_always"}},
        {"type": "command", "id": "01M", "cmd": {"kind": "interrupt"}},
        {"type": "command", "id": "01N", "cmd": {"kind": "configure", "mode": "plan"}},
        {"type": "command", "id": "01O", "cmd": {"kind": "take_control"}},
        {"type": "command", "id": "01P", "cmd": {"kind": "release"}},
        {"type": "ping"},
    ]
    parsed = [CLIENT.validate_python(f) for f in frames]
    assert isinstance(parsed[1], Subscribe) and parsed[1].after is None
    assert isinstance(parsed[2].cmd, Send) and parsed[2].cmd.dispatch == "steer"
    assert isinstance(parsed[3].cmd, AnswerRequest) and isinstance(parsed[4].cmd, InterruptTurn)
    assert [CLIENT.validate_json(CLIENT.dump_json(p)) for p in parsed] == parsed


@pytest.mark.parametrize("cmd", [
    {"kind": "answer", "request_id": "r-1"},
    {"kind": "answer", "request_id": "r-1", "decision": "deny", "option_id": "no1"},
    {"kind": "answer", "request_id": "r-1", "decision": "answer"},
    {"kind": "answer", "request_id": "r-1", "decision": "allow_once", "values": {"a": 1}},
    {"kind": "configure"},
    {"kind": "configure", "mode": "yolo"},
    {"kind": "send", "text": ""},
    {"kind": "send", "text": "x", "dispatch": "later"},
    {"kind": "rewind"},
])
def test_a_malformed_command_is_refused_at_the_boundary(cmd):
    with pytest.raises(ValidationError):
        CommandFrame.model_validate({"type": "command", "id": "01K", "cmd": cmd})


def test_configure_needs_only_one_of_mode_and_model():
    assert Configure(model="claude-opus-5-5").mode is None


def test_server_frames_round_trip():
    frames = [
        {"type": "event", "id": 7, "attempt": 1, "turn_no": 3, "ts": "2026-10-25T12:00:00Z", "event": "request.opened",
         "data": {"request_id": "r-1"}},
        {"type": "delta", "attempt": 1, "turn_no": 3, "stream": "m:1", "kind": "text", "offset": 0, "text": "I'll"},
        {"type": "synced", "high_water": 7},
        {"type": "state", "task": {"state": "idle"}},
        {"type": "control", "driver": {"actor": "bob", "until": None, "you": "watcher"}},
        {"type": "receipt", "id": "01K", "ok": False, "error": "not_driver", "detail": "alice is driving"},
        {"type": "error", "code": "lagged"},
        {"type": "pong"},
    ]
    for f in frames:
        assert SERVER.validate_python(f).type == f["type"]
    with pytest.raises(ValidationError):
        SERVER.validate_python({**frames[0], "event": "agent.delta"})


def test_a_receipt_is_ok_or_names_why_not():
    assert Receipt(id="01K", ok=True, turn_no=4).error is None
    for bad in ({"ok": True, "error": "batch"}, {"ok": False}):
        with pytest.raises(ValidationError):
            Receipt(id="01K", **bad)


def test_every_denial_has_an_http_status():
    assert set(DENIAL_STATUS) == set(get_args(DenialCode))


def test_every_live_payload_is_a_known_event_type():
    assert set(EVENT_PAYLOADS) <= set(get_args(EventType))
    with pytest.raises(ValidationError):
        UserMessage(source="steer", actor="alice", text="x")
    with pytest.raises(ValidationError):
        RequestResolved(request_id="r-1", outcome="allowed", by="person")


def test_link_frames_parse_both_ways():
    up = TypeAdapter(RunnerFrame)
    hello = up.validate_python({"type": "hello", "current": None, "ready": True})
    assert isinstance(hello, Hello) and hello.v == 3
    assert isinstance(up.validate_python({"type": "delta", "turn_no": 1, "stream": "m:1", "kind": "thought", "offset": 4,
                                          "text": "hm"}), Delta)
    with pytest.raises(ValidationError):
        up.validate_python({"type": "delta", "turn_no": 1, "stream": "m:1", "kind": "text", "offset": 0,
                            "text": "x" * (DELTA_MAX_CHARS + 1)})
    with pytest.raises(ValidationError):
        up.validate_python({"type": "events", "events": []})
    down = TypeAdapter(IngestFrame)
    dset = DirectiveSet(settings=ApplySettings(rev=1, settings=LiveSettings(mode="ask")), turn=Interrupt(turn_no=2))
    frame = down.validate_json(Directives(set=dset).model_dump_json())
    assert isinstance(frame, Directives) and frame.set == dset
    assert isinstance(down.validate_python({"type": "ack", "upto_seq": 41}), Ack)
