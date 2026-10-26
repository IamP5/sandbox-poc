"""The local clients' fold of aidlc.session.v1 frames: text merges by (stream, offset) without doubling, and a
pending prompt is announced again by every snapshot that lists it."""
from __future__ import annotations

import json

from aidlc.client.transcript import Block, Caught, Prompt, PromptClosed, Text, Transcript, parse

TASK = {"id": "t1", "state": "working"}
OPTIONS = [{"option_id": "allow", "kind": "allow_once", "label": "Allow"},
           {"option_id": "reject", "kind": "reject_once", "label": "Reject"}]


def frame(**f):
    return parse(json.dumps(f))


def snapshot(high_water: int, requests: list[dict] = ()):
    return frame(type="snapshot", snapshot={
        "task": TASK, "attempt": 1, "caps": None, "settings": {"mode": "ask"}, "settings_rev": 0,
        "settings_applied_rev": 0, "running_turn": 1, "queued_turns": [], "requests": list(requests),
        "missed_steers": [], "driver": {"actor": None, "until": None, "you": "watcher"}, "high_water": high_water})


def request(rid: str, fate: str = "pending", options: list[dict] = OPTIONS, tool_kind: str | None = "edit",
            rule_prefix: str | None = "app.py") -> dict:
    return {"request_id": rid, "attempt": 1, "kind": "permission", "turn_no": 1, "tool_call_id": "tc1",
            "title": "Write app.py", "tool_kind": tool_kind, "rule_prefix": rule_prefix, "options": options,
            "question_schema": None, "opened_at": "2026-10-26T12:00:00Z", "deadline": None, "fate": fate}


def event(eid: int, name: str, **data):
    return frame(type="event", id=eid, attempt=1, turn_no=1, ts="2026-10-26T12:00:00Z", event=name, data=data)


def delta(offset: int, text: str, stream: str = "m:1"):
    return frame(type="delta", attempt=1, turn_no=1, stream=stream, kind="text", offset=offset, text=text)


def shown(t: Transcript, *frames) -> str:
    return "".join(c.added for f in frames for c in t.apply(f) if isinstance(c, Text))


def test_deltas_and_durable_chunks_merge_without_doubling():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    out = shown(t, delta(0, "I'll add "), delta(9, "a refunds"),
                event(1, "agent.text", stream="m:1", offset=0, text="I'll add a ref"),
                delta(18, " module"),
                event(2, "agent.text", stream="m:1", offset=14, text="unds module", final=True))
    assert out == "I'll add a refunds module"


def test_a_piece_past_a_hole_waits_until_the_durable_chunk_fills_it():
    t = Transcript()
    assert shown(t, delta(6, "world")) == ""
    assert shown(t, event(1, "agent.text", stream="m:1", offset=0, text="hello ")) == "hello world"


def test_out_of_order_and_repeated_pieces_add_each_character_once():
    b = Block("text", 1)
    pieces = [(3, "def"), (0, "abc"), (6, "ghi"), (0, "abcdef"), (2, "cdefgh"), (9, "")]
    assert "".join(b.merge(o, p) for o, p in pieces) == "abcdefghi"


def test_an_event_at_or_below_the_cursor_is_dropped():
    t = Transcript()
    t.apply(snapshot(2))
    assert shown(t, event(1, "agent.text", stream="m:1", offset=0, text="a"),
                 event(2, "agent.text", stream="m:1", offset=1, text="b")) == "ab"
    t.apply(frame(type="synced", high_water=2))
    assert t.cursor == 2
    assert t.apply(event(2, "agent.text", stream="m:1", offset=1, text="b")) == []


def pending_prompts(changes) -> list[str]:
    return [c.request.request_id for c in changes if isinstance(c, Prompt) and c.pending]


def test_a_pending_prompt_is_announced_once_per_catch_up_after_the_history():
    t = Transcript()
    assert pending_prompts(t.apply(snapshot(5, [request("r-1")]))) == []
    assert t.apply(event(5, "request.opened", request_id="r-1", kind="permission", title="Write app.py", options=[])) == []
    synced = t.apply(frame(type="synced", high_water=5))
    assert pending_prompts(synced) == ["r-1"] and synced[-1] == Caught(5, True)
    t.apply(snapshot(5, [request("r-1")]))
    assert pending_prompts(t.apply(frame(type="synced", high_water=5))) == ["r-1"], "again after a reconnect"
    gone = t.apply(snapshot(6, []))
    assert [c.request_id for c in gone if isinstance(c, PromptClosed)] == ["r-1"] and t.pending == []


def test_a_request_opened_live_is_announced_at_once():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    assert pending_prompts(t.apply(event(1, "request.opened", request_id="r-2", kind="permission", title="Run",
                                         options=OPTIONS))) == ["r-2"]


def test_history_marks_only_the_first_catch_up():
    t = Transcript()
    t.apply(snapshot(1))
    [old] = t.apply(event(1, "agent.text", stream="m:1", offset=0, text="old"))
    t.apply(frame(type="synced", high_water=1))
    t.apply(snapshot(1))
    [caught_up] = t.apply(event(2, "agent.text", stream="m:1", offset=3, text=" new"))
    assert (old.history, caught_up.history) == (True, False)


def test_a_request_resolved_before_the_snapshot_replays_as_history_not_a_prompt():
    t = Transcript()
    t.apply(snapshot(2))
    [opened] = t.apply(event(1, "request.opened", request_id="r-1", kind="permission", title="Write", options=OPTIONS))
    assert (opened.pending, opened.history) == (False, True)
    assert t.pending == []


def test_a_delta_of_a_kind_the_client_does_not_show_adds_no_text():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    tool_output = frame(type="delta", attempt=1, turn_no=1, stream="t:tc1", kind="tool_output", offset=0, text="ls")
    assert shown(t, tool_output, delta(0, "done")) == "done"


def lagged(t: Transcript, high_water: int) -> None:
    t.apply(snapshot(high_water))
    t.apply(frame(type="error", code="lagged", detail="more than 10000 events behind"))
    t.apply(frame(type="synced", high_water=high_water))


def test_after_lagged_the_block_in_progress_shows_from_where_it_arrives():
    t = Transcript()
    lagged(t, 40)
    assert shown(t, delta(120, "and then"), delta(128, " it passed")) == "… and then it passed"
    assert shown(t, event(41, "agent.text", stream="m:1", offset=120, text="and then it passed.")) == "."


def test_after_lagged_a_block_the_client_held_jumps_its_hole():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    assert shown(t, delta(0, "Reading")) == "Reading"
    lagged(t, 9000)
    assert shown(t, delta(300, "done.")) == "… done."


def test_a_durable_chunk_past_a_hole_ingest_refused_shows_with_the_rest():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    assert shown(t, event(1, "agent.text", stream="m:1", offset=0, text="first "),
                 delta(18, " third"), event(3, "agent.text", stream="m:1", offset=12, text="second"),
                 delta(24, " fourth")) == "first … second third fourth"


def test_a_durable_chunk_wins_over_a_delta_parked_at_the_same_offset():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    shown(t, event(1, "agent.text", stream="m:1", offset=0, text="ab"))
    assert shown(t, delta(5, "a draft"), event(3, "agent.text", stream="m:1", offset=5, text="the final")) == "… the final"


def test_offsets_count_code_points_so_emoji_across_deltas_and_chunks_merge_once():
    t = Transcript()
    t.apply(snapshot(0))
    t.apply(frame(type="synced", high_water=0))
    out = shown(t, delta(0, "Ship it 🚀"), delta(9, " then 👋🏽"),
                event(1, "agent.text", stream="m:1", offset=0, text="Ship it 🚀 then 👋"),
                event(2, "agent.text", stream="m:1", offset=16, text="🏽 bye", final=True),
                delta(21, "!"))
    assert out == "Ship it 🚀 then 👋🏽 bye!"


ALWAYS = [OPTIONS[0], {"option_id": "always", "kind": "allow_always", "label": "Always"}, OPTIONS[1]]


def snapshot_choices(**req) -> list[str]:
    """The choices of a prompt this client knows only from the snapshot, as after lagged: no request.opened."""
    t = Transcript()
    t.apply(snapshot(7, [request("r-1", options=ALWAYS, **req)]))
    t.apply(frame(type="synced", high_water=7))
    return [c.text for c in t.choices(t.pending[0])]


def test_a_prompt_known_only_from_the_snapshot_says_which_commands_allow_always_covers():
    assert snapshot_choices(tool_kind="execute", rule_prefix="npm test") == [
        "Allow", "always allow commands starting with `npm test`", "Reject"]
    assert snapshot_choices(tool_kind="edit", rule_prefix="src/app.py") == ["Allow", "always allow edit `src/app.py`", "Reject"]


def test_a_prompt_known_only_from_the_snapshot_offers_no_allow_always_when_no_rule_is_stored():
    assert snapshot_choices(tool_kind="execute", rule_prefix=None) == ["Allow", "Reject"]
