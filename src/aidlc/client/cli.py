from __future__ import annotations

import argparse
import asyncio
import logging
import os
import socket
import sys

from .config import Config, ConfigError, load, save

LOGIN_HELP = """\
Save where dispatch-api is and who you are to ~/.config/aidlc/config.json (mode 0600).

This is the kind and development login: a tenant token and the person's name, which dispatch-api trusts as
X-Actor only where it is configured to (the kind cluster). Production sign-in (an OIDC device flow that yields
the person's own token) is not built yet."""


def client_id(kind: str) -> str:
    return f"aidlc-{kind}@{socket.gethostname()}"[:200]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="aidlc", description="Drive AIDLC live agent sessions from your machine.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    login = sub.add_parser("login", help="save the server, token and actor", description=LOGIN_HELP,
                           formatter_class=argparse.RawDescriptionHelpFormatter)
    login.add_argument("--server", required=True, help="dispatch-api's public URL, e.g. http://localhost:8080")
    login.add_argument("--token", required=True, help="the tenant API token, or @FILE to read it from a file")
    login.add_argument("--actor", required=True, help="your name as the session records it")

    def connection_flags(p: argparse.ArgumentParser) -> None:
        p.add_argument("--server", help="override the saved server")
        p.add_argument("--token", help="override the saved token (@FILE reads a file)")
        p.add_argument("--actor", help="override the saved actor")

    attach = sub.add_parser("attach", help="a terminal UI on a live session",
                            description="Stream a live session and drive it: type to send, digits answer a prompt, "
                                        "Esc interrupts, Shift-Tab cycles the mode, /help lists the rest.")
    attach.add_argument("task", help="the task id")
    attach.add_argument("--watch", action="store_true", help="watch only: never send a command or take control")
    attach.add_argument("--plain", action="store_true",
                        help="line-oriented output and commands read from stdin, for scripts (implied without a TTY)")
    connection_flags(attach)

    shell = sub.add_parser("shell", help="a terminal on the task's sandbox",
                           description="Open the sandbox's shared shell in this terminal, the one the agent works in. "
                                       "Sign in to a vendor's CLI here for a subscription task. Ctrl-] detaches and "
                                       "leaves the shell running.")
    shell.add_argument("task", help="the task id")
    shell.add_argument("--view", action="store_true", help="watch only: your keystrokes are not sent")
    shell.add_argument("--takeover", action="store_true", help="take control from another of your own terminals")
    connection_flags(shell)

    acp = sub.add_parser("acp", help="an ACP agent on stdio, for Zed and other ACP editors",
                         description="Speak ACP v1 on stdin/stdout, bridged to the task's live session. Point the "
                                     "editor's custom agent at `aidlc acp <task>`.")
    acp.add_argument("task", nargs="?", help="the task id (else session/new must name it, or --repo and --agent start one)")
    acp.add_argument("--repo", help="for a new task: the repository name[@base_ref]")
    acp.add_argument("--agent", help="for a new task: the agent kind (stub, claude_code, codex, copilot, kiro)")
    acp.add_argument("--log", help="write the bridge's log here (stdout carries the protocol)")
    connection_flags(acp)

    args = parser.parse_args(argv)
    try:
        if args.cmd == "login":
            path = save(Config(server=args.server.rstrip("/"), token=_token(args.token), actor=args.actor))
            print(f"saved to {path}")
            return 0
        cfg = load(args.server, _token(args.token) if args.token else None, args.actor)
    except ConfigError as exc:
        print(f"aidlc: {exc}", file=sys.stderr)
        return 2

    if args.cmd == "attach":
        from .attach import attach as run_attach
        from .connection import LiveClient

        plain = args.plain or not (sys.stdin.isatty() and sys.stdout.isatty())
        client = LiveClient(cfg, args.task, client_id("watch" if args.watch else "attach"))
        try:
            return asyncio.run(run_attach(client, args.watch, plain))
        except KeyboardInterrupt:
            return 130

    if args.cmd == "shell":
        from .shell import ShellError
        from .shell import shell as run_shell

        try:
            return asyncio.run(run_shell(cfg, args.task, args.view, args.takeover))
        except ShellError as exc:
            print(f"aidlc: {exc}", file=sys.stderr)
            return 1

    from .acp import NewTask, serve_stdio

    logging.basicConfig(filename=args.log, level=logging.INFO if args.log else logging.WARNING,
                        format="%(asctime)s %(name)s %(message)s")
    new_task = None
    if args.repo or args.agent:
        if not (args.repo and args.agent):
            print("aidlc: a new task needs both --repo and --agent", file=sys.stderr)
            return 2
        repo, _, ref = args.repo.partition("@")
        new_task = NewTask(repo=repo, base_ref=ref or "main", agent=args.agent)
    return asyncio.run(serve_stdio(cfg, args.task, new_task, client_id("acp")))


def _token(value: str) -> str:
    if value.startswith("@"):
        with open(os.path.expanduser(value[1:])) as f:
            return f.read().strip()
    return value


if __name__ == "__main__":
    sys.exit(main())
