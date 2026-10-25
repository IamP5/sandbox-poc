# Synthesis: interactive sessions on OpenSandbox

Base: candidate A. The cross-judge (Fable) and the picker chose it independently. Its dedup needs no clock. The sandbox id binds once, a grant is minted only for the bound id, and a reaper keyed off the bind deletes any other labelled sandbox. Its security posture needed no fixes: the ticket travels in the first frame, the audit stores byte counts and not keystrokes, and dispatch-api cannot reach the OpenSandbox server.

The candidates converged on the shape:
- The task is the session, and turns are its unit of publish.
- The runner pulls work over a long poll, after one execd start.
- A separate `dispatch-attach` holds the OpenSandbox key. Single-use tickets and a Postgres controller lease gate attach.
- Kiro is an opt-in exception in its own pool behind an allowlisting proxy.

That agreement is a signal, so the synthesis keeps the shape and changes details.

## Changes to A

| Change | Source | Why |
|---|---|---|
| The API owns `turn` and ingest owns `turn_run` (hand-out time plus report). Interrupt and assignment come from the pure `directive_for` over those rows. The reconciler loses `AssignTurn` and `InterruptTurn` | B's derived turn state; Fable's reader-load score for A | One fewer table and two fewer actions. A follow-up skips a reconciler hop |
| The API's turn insert and the reconciler's close both take `SELECT ... FOR UPDATE` on the task row. Close is refused while a turn has no done report. A turn is refused once a close is decided | Fable bug: A's idle close could drop an accepted follow-up | Serializes the only API/reconciler write race |
| ProbeRunner reads a state file the runner writes (`running pid`, then its exit code), not the execd command status. `runner_command_id` is gone | Fable bug: a duplicate StartRunner left the DUPLICATE process's id recorded, so a probe read exit 5 as INFRA | A repeat start is harmless. The probe sees the daemon that holds the lock |
| Ingest answers 410 to a grant whose attempt is not the task's latest attempt without an outcome | B (api.py:132) | A zombie runner from a LOST attempt cannot report or claim turns |
| Unique partial index on `attempt(task_id) WHERE outcome IS NULL` | B (schema.sql:36) | I1 is held by the schema, not only by `decide` |
| `AgentProfile` carries the adapter, wire, credential, egress and install check. `AgentKind` is still the wire enum, and a test pins `set(AGENTS) == set(AgentKind)` | A plus B's `install_check` | One list drives API validation, gateway routing, pool choice and the image check |
| `caps` on the task view (`terminal`, `follow_up`) | B | The app learns what it may offer without knowing backends |

## Kept from A as written

- The set-once bind, grant-after-bind and `strays`.
- `admit()` instead of Kueue, and deleting the Job backend.
- `directive_for`, the cumulative per-turn checkpoint and FinalReport, deterministic commits chained by parent, and cold-attempt history briefs.
- The stub as a fake CLI that prints Claude stream-json, with per-turn modes in the instruction.
- The gateway's `route_allowed` check, and the vendor credential fetched from the gateway with the grant.

## Rejected

- B's claim fence with `CLAIM_SETTLE_S`. It is a timing assumption, and Fable showed a slow create defeats it.
- B's keeping the Job backend behind `tenant.backend`. It means two observe paths and gates the terminal on the backend.
- B's ticket in the query string and keystroke audit.

## Measured after the candidates (feeds the constants)

- List-by-metadata shows a new sandbox on the first poll after create returns, 5/5, with a lag of 5-20 ms (`.local/spike-list-lag.txt`). `LIST_LAG_GRACE` stays as a defensive margin and is not load-bearing.
- A background execd command returns in 217 ms and survives the request (`.local/spike-bg.txt`).
