"""Changes to src/aidlc/runner/daemon.py. The pull loop, reports, seat, redaction and exit codes stay.

The daemon is now also the session host. Its loop (pseudocode of the whole attempt):

    take lock; write state.json; set PR_SET_DUMPABLE(0)        # same uid as the agent: keep /proc/<runner> closed
    sink.emit(runner.started)
    view = SessionView(epoch=f"{attempt.name}.{boot_nonce}")
    server = SessionServer(view, broker, commands=self, check=relay_token_check(grant))
    await server.start()                                         # 127.0.0.1:47321, before any agent exists
    inp = GET /input; seat; clone; emit repo.cloned
    loop:
        directive = GET /inbox?current=<turn>&ready=1&config=<applied_rev>[&signed_in=]
        RunTurn   -> start run_turn in the background (unchanged gate: one at a time, ignore while running)
        Interrupt -> agent.cancel() if that turn runs
        Configure -> agent.configure(cfg) (or keep it for a lazy start); applied_rev = cfg.rev;
                     publish SessionState; emit session.config{by: directive}
        Close     -> wait for a straggler; agent.close(); server.close(4000, reason); final(); exit 0
        Wait      -> poll again
    and, from the session server, at any time:
        interrupt(turn_no, by)  -> same as the Interrupt directive, attributed
        steer(turn_no, text, by)-> agent.steer(text); publish UserMessage(via=steer); emit user.steer
        answer                  -> PermissionBroker.resolve (the server calls it directly)

    run_turn(turn):
        emit turn.started; publish TurnItem(running) and UserMessage(via=turn)
        agent = agent or open_agent(kind, ctx) and start(config)       # first turn after the sign-in gate
        outcome = await agent.prompt(turn.turn_no, prompt(turn), sink=self)   # streams to the view as it goes
        broker.cancel_all("turn ended")                                # nothing may wait past its turn
        snapshot, verify, clip, withhold_secrets, TurnReport           # unchanged
        publish TurnItem(status); emit turn.finished; flush; PUT report

Batch is the same loop: mode AUTO, nobody connects, the server idles. Nothing in batch waits on a person.
"""
from __future__ import annotations

from dataclasses import dataclass

from ..contracts_live import Mode, SessionConfig
from ..wire import Ack, Approval, Item, Question
from .agent import AgentSession
from .session_server import PermissionBroker, SessionServer, SessionView


@dataclass
class LiveState:
    """What Session gains. applied_rev is reported on every poll; the agent starts lazily."""

    view: SessionView
    server: SessionServer
    broker: PermissionBroker
    agent: AgentSession | None = None
    config: SessionConfig = SessionConfig()
    applied_rev: int = 0


class SessionLive:
    """The methods daemon.Session gains (shown as a mixin for the sketch). It implements both the server's
    Commands protocol and the driver's LiveSink, so the chain is server -> Session -> agent, two hops."""

    live: LiveState

    # ---------------------------------------------------------------- Commands (from the session server)

    def interrupt(self, turn_no: int, by: str) -> Ack:
        """Ack(not_running) unless turn_no is the running turn. Sets running.stop, which run_turn turns into
        agent.cancel(). Idempotent: a second interrupt of a stopping turn is ok. The turn's turn.finished event
        then carries interrupted_by, so the durable timeline says who stopped it."""
        raise NotImplementedError

    async def steer(self, turn_no: int, text: str, by: str) -> Ack:
        """Ack(unsupported) when caps.steer is false (the client then queues a turn through the API instead).
        The text passes the redactor before it is published or emitted, like any agent-visible input."""
        raise NotImplementedError

    # ---------------------------------------------------------------- LiveSink (from the agent driver)

    def item(self, item: Item, done: bool) -> None:
        """server.publish(item); when done, the coarse event too: agent.message (whole text), agent.tool_use
        (status, diff stats), never deltas."""
        raise NotImplementedError

    async def ask(self, item: Approval | Question) -> tuple[dict, str]:
        """broker.ask(item, self.live.config.mode, approval_deadline(...)) and map the answer to ACP."""
        raise NotImplementedError

    # ---------------------------------------------------------------- directive

    async def configure(self, cfg: SessionConfig) -> None:
        """Apply, then report. If the agent refuses a mode at runtime (an option id it does not know), the rev is
        still recorded as applied, and session.config carries the failure. Holding the rev back would make
        directive_for re-hand the same Configure on every poll. The API's config_refusal keeps this case rare."""
        raise NotImplementedError


def relay_token_check(grant_task: str, grant_attempt: int, grant_sandbox: str, verify_pem: bytes):
    """-> TokenCheck. Verifies the Ed25519 signature with the mounted public key, exp, the (task, attempt,
    sandbox) triple against the runner's own grant body, and single use of the nonce."""
    raise NotImplementedError


def unattended_rule(mode: Mode, interactive: bool) -> str:
    """The prompt file's rules line, now conditional: batch keeps "You run unattended. Nobody will answer
    questions."; an interactive session says a person may answer and may steer."""
    raise NotImplementedError
