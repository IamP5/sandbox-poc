# Rubric (picker and cross-judge only)

1. **Experience.** Driving a pod session from the app feels like local Claude Code or Codex: first token and permission prompts arrive with no perceptible relay lag, interrupt is immediate, reconnect restores everything including a pending prompt, and watchers cannot fight the driver.
2. **Vendor coverage and honesty.** All four real agents plus the stub get a live path. Each vendor's gaps against the chosen protocol are named, with what fills them, and nothing claims a feature an adapter does not have.
3. **Security.** No new path lets a browser or another sandbox reach execd or the OpenSandbox key. Every new ingress or egress is authorized per task and per actor, owner-only rules hold for subscriptions, and permission answers are attributable in an audit.
4. **Correctness under crashes.** A lost runner, control-plane restart, client disconnect, or sandbox loss converges. Pending prompts, queued messages and the per-turn commit have one owner each and a defined fate.
5. **Reader load and diff.** Smallest coherent change to the built system. One canonical event and command model, one place that knows each vendor's quirks, no second lifecycle beside `decide`, and batch is a policy on the same path.
6. **Verifiable on kind.** Each guarantee maps to an e2e or isolation check that runs with the stub and no LLM keys.
