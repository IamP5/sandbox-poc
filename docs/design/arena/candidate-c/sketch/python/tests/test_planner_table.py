"""Sketch of the table that IS the lifecycle spec. Runs with no cluster (U2). Each row: stored state + observation + clock
-> expected patch/action. Plus two properties: terminal immutability and plan-idempotence."""
import pytest

# (name, phase, cancel, obs, clock_offsets, expect)
ROWS = [
    ("queued_gets_slot",            "queued",    False, None,                  {}, "create+scheduled"),
    ("queued_over_cap_waits",       "queued",    False, None,                  {"slots": 0}, "noop"),
    ("queued_cancel_is_immediate",  "queued",    True,  None,                  {}, "cancelled"),
    ("crash_after_create",          "queued",    False, "PENDING",             {}, "scheduled"),          # create ok, patch lost
    ("running_observed",            "scheduled", False, "RUNNING",             {}, "running+started_at"),
    ("success",                     "running",   False, "EXITED:ok",           {}, "succeeded"),
    ("agent_failed",                "running",   False, "EXITED:failed",       {}, "failed:AgentFailed"),
    ("capped",                      "running",   False, "EXITED:capped",       {}, "failed:Capped"),
    ("exited_no_message",           "running",   False, "EXITED:none",         {}, "failed:NoResult"),
    ("cancel_running_destroys",     "running",   True,  "RUNNING",             {}, "destroy"),
    ("cancel_then_absent",          "running",   True,  None,                  {}, "cancelled"),
    ("result_beats_cancel",         "running",   True,  "EXITED:ok",           {}, "succeeded"),          # I3
    ("timeout_destroys",            "running",   False, "RUNNING",             {"running_for": 4000}, "destroy"),
    ("timeout_then_absent",         "running",   False, None,                  {"running_for": 4000}, "timed_out:Timeout"),
    ("startup_timeout",             "scheduled", False, "PENDING",             {"scheduled_for": 400}, "destroy"),
    ("backstop_fired",              "running",   False, "EXITED:backstop",     {}, "timed_out:DeadlineBackstop"),
    ("sandbox_vanished",            "running",   False, None,                  {}, "failed:SandboxLost"),
    ("terminal_with_live_sandbox",  "cancelled", False, "RUNNING",             {}, "destroy"),            # self-heal
    ("terminal_is_immutable",       "succeeded", True,  None,                  {}, "noop"),               # I2
]


@pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
def test_decide_one(row):
    raise NotImplementedError  # build TaskRecord/Observation from the row, call decide_one, compare


def test_plan_is_idempotent():
    raise NotImplementedError  # hypothesis: apply(plan(s)) then plan again => no patches, no creates


def test_terminal_never_leaves():
    raise NotImplementedError  # hypothesis: for any obs sequence, once phase is terminal, phase never changes
