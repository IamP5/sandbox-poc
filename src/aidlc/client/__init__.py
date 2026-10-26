"""Local clients of aidlc.session.v1: `aidlc attach` (a terminal UI) and `aidlc acp` (an ACP agent for editors).

Both hold only the person's API token and reach only dispatch-api's public port. A client is one more watcher
until it sends a command, which takes the driver lease like any tab of the same person.
"""
