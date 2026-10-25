"""Shape check for the seam: what a managed provider backend has to do. NOT built in the PoC.

Example: E2B (same shape fits AgentCore Runtime, Northflank, Modal).

  ensure(spec):
    - under the reconciler's leader lock (capabilities.atomic_named_create=False makes the
      reconciler refuse to run without holding it)
    - list sandboxes with metadata {"aidlc_attempt": spec.ref.name}; if found -> return
    - own admission: if running count for spec.tenant >= tenant cap -> keep the attempt in
      a backend-local pending set (re-tried on every resync); else create:
        Sandbox.create(template=<runner image built as an E2B template>,
                       metadata={"aidlc_attempt": name}, timeout=spec.hard_deadline_s,
                       envs={GATEWAY_URL: <public gateway, mTLS>, INGEST_URL: ...},
                       files={"/etc/aidlc/task.json": ..., "/etc/aidlc/grant": spec.grant})
        then start the runner entrypoint as a background command
  observe/changes: poll list(metadata filter) every N s; map provider states to SandboxPhase;
    digest from the runner's /etc/aidlc/outcome.json file (no termination message there)
  terminate: kill(sandbox_id)          release: no-op (provider GC on kill/timeout)

What carries over unchanged: domain.decide, the store, the API, the runner image and its
contract, the gateway and grants. What changes: egress (the gateway must be reachable from
the provider, so it gets a public mTLS/grant-authenticated endpoint) and admission (moves
from Kueue into this backend).
"""
from __future__ import annotations

from dispatch.backends.base import BackendCapabilities

CAPABILITIES = BackendCapabilities(atomic_named_create=False, native_admission=False, max_hard_deadline_s=24 * 3600)
