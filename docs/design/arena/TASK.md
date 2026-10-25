# Arena task: design the coding-agent dispatch platform (PoC on kind, path to prod)

## Problem
An org runs a collaborative AIDLC app (like AWS collaborative AI-DLC). Downstream of its
Construction phase, the app must trigger coding agents for one or more tasks at once. Each
agent runs in an isolated sandbox in Kubernetes, works on a git repo, and returns a result
(branch/patch + summary). The app needs per-task status, cancellation, and timeouts.

## Fixed constraints (from the user)
- Kubernetes + KEDA. The PoC runs on a local kind cluster (already up: 1 control plane +
  2 workers labeled `sandbox.aidlc.io/pool=agents`, k8s v1.36, KEDA 2.21.0 installed,
  kindnet enforces NetworkPolicy, verified).
- A dispatch API in Python or Spring Boot (research recommends Python/FastAPI).
- No ANTHROPIC_API_KEY on the dev machine: the agent runner needs a deterministic stub mode
  for the PoC and a real Claude Code / Claude Agent SDK mode enabled by a Secret.
- Docker Desktop on macOS arm64: no /dev/kvm (no Kata/Firecracker), gVisor maybe, kernel
  5.15 (hostUsers:false likely fails).

## Grounding (read all of these first)
- docs/research/01-isolation.md
- docs/research/02-orchestration.md
- docs/research/03-platforms.md
- docs/research/04-agent-runtime.md (may still be missing; skip if absent)
- docs/research/05-control-plane.md

## Deliverable (write ONLY inside your candidate directory)
1. `DESIGN.md` per the rationale template: Problem, Usage (caller's view first: the HTTP calls
   the AIDLC app makes and what comes back), Shape, Tradeoffs accepted, Alternatives
   considered, Open questions and risks, Next implementation step.
2. `sketch/` with the type sketch: Python modules (Pydantic models, enums, function
   signatures with `raise NotImplementedError` bodies and TODO pseudocode), plus the key
   Kubernetes manifests (as YAML sketches) that the design depends on.
3. A component diagram in Mermaid inside DESIGN.md.
4. A PoC build plan: ordered units, each ending in a concrete check runnable on kind.

Must answer explicitly: where state lives and who owns it; how one task maps to one
sandbox; how dispatch dedups; how status/logs get back; how cancel and timeout work;
what KEDA scales and why; the isolation layers in the PoC vs prod; how secrets/egress
are handled; how the agent's output leaves the sandbox; the seam that would let a managed
sandbox provider (E2B, AgentCore, ...) replace the k8s backend later.
