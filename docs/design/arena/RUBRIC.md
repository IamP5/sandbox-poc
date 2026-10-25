# Rubric (picker + cross-judge only; runners do not see this)
1. Constraint fit: KEDA is used where it earns its place, Python API, buildable on this kind cluster in about a day.
2. Task lifecycle correctness: idempotent dispatch, status, cancel, timeout, crash/retry behavior converge (no lost or doubled tasks).
3. Single owner per piece of state; no split ownership between DB, queue, and k8s objects.
4. Isolation and secret posture: layered, honest about what kind can and cannot prove.
5. Interface depth: small public API and provider seam that hide real complexity; no pass-through layers.
6. Production path: what changes from PoC to prod is named and does not require a rewrite.
