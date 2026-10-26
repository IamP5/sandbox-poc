# Synthesis: live agent sessions from outside the cluster

Base: candidate A. The picker and the cross-judge (Fable) chose it independently, at 24 points against 21 for B and 21 for C. The control plane owns the log, the pending-request rows and the driver lease, so a reconnect and a pending prompt survive attach, proxy and dispatch-api restarts. Nothing new listens in the pod. ACP stays an in-pod normalizer behind one `Dialect` table. `directives_for` and `plan_command` are pure, so the crash simulator keeps its meaning.

## Where the candidates converged

All three put the same thing inside the pod. The runner holds one long-lived agent process per attempt and speaks ACP v1 to it over stdio. It advertises `fs: false, terminal: false`. Copilot goes through our own ACP agent over `@github/copilot-sdk`, because `copilot --acp` auto-approves tool calls (#4537). All three reject a pod UI opened through the OpenSandbox ingress with `secureAccess` links. A and B also agree on the hop out of the pod: the runner dials one WebSocket to ingest :8081, an edge every pool already has. That agreement is a signal, so the synthesis keeps the shape.

They differ at the edge. A speaks our own `aidlc.session.v1` protocol to clients, and gives editors a local `aidlc acp` bridge. B speaks ACP to every client through a rewriting gateway. C keeps the live session on a loopback server in the pod and reaches it through attach.

## The product answer: app outside the cluster, no pod UI in v1

A person drives the session from the AIDLC app, or from a local client (`aidlc attach` in a terminal, `aidlc acp` for Zed and other ACP editors). Both speak the same protocol to dispatch-api. The "link" the app hands out is a deep link to its own session page, plus a copyable `aidlc attach <task>` line.

A pod-served UI does not ship. The only way into a pod is a server proxy that does not authenticate in our deploy (measured), behind one NetworkPolicy. A direct `secureAccess` link is a bearer capability, not bound to a person, with no lifetime cap and no revocation short of rotating a cluster key. C's relayed pod UI is the only credible variant, and it still runs JavaScript the agent can tamper with, cannot queue a turn, and adds an impersonation window. A later pod-served page for dev-server previews may go through the ticketed attach relay to execd `/proxy/<port>`, which was measured to carry HTTP and WebSocket on 1.1.1. It is never the agent session.

## Changes to A

| Change | Source | Why |
|---|---|---|
| The turn clock pauses while a request waits on a person. `turn_deadline` adds the summed waits of the run's requests, open ones up to now. The runner's soft deadline subtracts the same waits | B (`domain_live.py:174`), judge bug in A | "Close the laptop, come back later" held only for `turn_timeout_s` in A. `permission_timeout_s` and the idle timer still bound the wait |
| `POST /v1/tasks/{id}/turns` stays as a thin alias onto `LiveService.submit(Send{queue or interrupt})` | judge | A deleted it for no protocol gain. The app's follow-up call keeps its shape |
| `attempt.link_epoch` records the dispatch-api replica that holds the runner's link. A new link takes the next epoch, and the older socket closes 4409 | B (`attempt.runner_conn`), judge bug in A | Two replicas could each think they hold the runner's link |
| A `Delta` frame over 4096 characters splits into several frames with advancing offsets | judge bug in A | No client sees a hole between the delta and the 250 ms durable chunk |
| Allow-always answers become `allow_rule` rows for the task, so a retried attempt does not ask again for the same tool kind | B (`schema_live.sql:71`) | Closes A's open question 9 without vendor-specific matching: the rule keys on the ACP tool `kind` and title prefix the runner already normalizes |
| The cancel ladder: `session/cancel`, 10 s, then kill and respawn the agent and emit `agent.restarted`. Stub markers `[stub:stuck]`, `[stub:secret]` and `[stub:ask2]` prove it | B (`runner_live.py:188`, `stub_acp.py`) | A's `restart()` had no e2e |
| The runner sets `PR_SET_DUMPABLE(0)` and starts the agent with `PR_SET_PDEATHSIG` | C (`daemon.py:5`, `agent.py:165`) | The agent runs as the same uid. Without this it can read `/proc/<runner>/environ`, which holds `AIDLC_GRANT`. Only C said so |
| The task view carries `needs: "answer"` while a request is pending | C (`approval_view`) | A task list can show "waiting for you" from the existing SSE feed, with no live socket |
| Subscription-mode Claude keeps the turn-by-turn CLI path until a stream-json translator exists. The live path uses `claude-agent-acp` in gateway mode only, with its `claude-ai-login` method hidden | B, grounding/acp.md section 5 | Anthropic's Agent SDK terms bar third-party products from offering claude.ai login. Live subscription Claude is an open question, not a silent default |

## Kept from A as written

- Three hops and three protocols: `aidlc.session.v1` at the edge, the link from runner to ingest, ACP v1 over stdio.
- `directives_for` pushes the attempt's whole desired state as one `DirectiveSet`, each item keyed, so a resend is a no-op.
- Two lanes with one coordinate system: durable `agent.text` chunks every 250 ms in the existing `event` table, ephemeral deltas every 50 ms over NOTIFY, both addressed by `(stream, offset)` after redaction.
- A queued message is a turn row. A steer is its own row targeting the running turn. A pending request is derived as expired when its attempt has an outcome.
- The per-person driver lease. Terminal control follows the driver.
- The `Dialect` record per vendor and `LIVE_CAPS`, pinned equal to `AgentKind` by a test.

## Rejected

- B's ACP at the edge. The gateway would be an ACP agent, an ACP client, a rewrite table and a compactor at once, with per-connection id maps. The judge found a hanging `session/prompt` after a gateway restart, a steer promoted twice, and a queue wiped by `session/cancel`. Editors get the same outcome from A's local bridge.
- B's steer promotion to a queued turn. Report-first ordering promotes a steer the agent already applied. A missed steer shows as `missed` instead, and the client offers to queue it.
- C's in-pod live log. It dies with the pod, and every live byte rides the single-active server proxy.
- C's whole-text re-sends every 50 ms. They are quadratic in message length on a non-LAN path.

## Measured during the arena (feeds the constraints)

- The OpenSandbox server proxy returns execd data without the API key in our single-tenant deploy. dispatch-api cannot reach the server. The NetworkPolicy holds and is the only barrier (grounding/opensandbox.md).
- The nested path `/proxy/44772/proxy/<port>` carries HTTP and WebSocket to a loopback server on 1.1.1.
