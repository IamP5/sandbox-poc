# Rubric (picker and cross-judge only)

1. Experience: the TL/dev loop (start with an agent, follow live, send a follow-up, attach a terminal, watch vs control, close) is simple for the app to call and feels immediate.
2. Correctness under crashes: idempotent dispatch, one live sandbox per task, cancel/timeout/retry/publish converge after a crash at any point; the server-generated-id problem is solved without a race.
3. Reader load and diff: smallest coherent change to the existing code; deep interfaces; no duplicated lifecycle rules; the domain lives in one pure function or structure.
4. Security: no provider or OpenSandbox key in a sandbox or browser; attach is authorized per task and audited; execd unreachable except from the OpenSandbox server; Kiro's exception is explicit and contained.
5. Verifiable on kind with the stub agent: each guarantee maps to a check in e2e/check-isolation.
6. Agent extensibility: adding a sixth agent is one registry entry plus one adapter, with argv/events unit-testable.
