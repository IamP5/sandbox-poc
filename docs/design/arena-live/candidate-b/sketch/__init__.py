"""Candidate B sketch: ACP end to end. Types and signatures only; bodies raise NotImplementedError.

Module map (one hop per module, plus the pure domain):
  contracts_live  the AIDLC ACP profile: pinned ACP v1 subset, our `_aidlc/*` extensions, the live agent registry
  domain_live     pure rules: prompts become turns, agent requests, steers, settings, the driver, directive_for
  gateway         dispatch-api's ACP endpoint for clients and its ACP link to runners (the only rewriter)
  runner_live     the in-pod ACP proxy: one long-lived agent child, the upstream link, coalescing and redaction
  adapters_live   one adapter per vendor; the only code that knows a vendor's ACP dialect
  stub_acp        the deterministic ACP stub agent for kind
  shim            `aidlc-acp`: stdio ACP for Zed and other local clients, WebSocket ACP to the gateway
  schema_live.sql new and changed tables
  copilot_acp.ts  the Node ACP agent over @github/copilot-sdk
  web_client.ts   the AIDLC web app's call sites on @agentclientprotocol/sdk
"""
