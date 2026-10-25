-- Delta to db/schema.sql. Same rule as the file it extends: each column has one writer role.
--   aidlc_api      seat_consent, tenant_subscription, deposit_ticket, seat_intent (INSERT); attempt.signed_in* (ingest, in the poll)
--   aidlc_broker   seat_credential, seat_lease, credential_audit; deposit_ticket.used_at; deletes the seat_intent rows it served
--   everyone else  nothing here. No role but aidlc_broker can SELECT seat_credential.sealed.

-- Ownership and the fields admit() and authorization read, derived from the immutable spec (no second copy to sync).
ALTER TABLE task
  ADD COLUMN owner   text GENERATED ALWAYS AS (spec->>'owner') STORED,
  ADD COLUMN auth    text GENERATED ALWAYS AS (spec->'agent'->>'auth') STORED,
  ADD COLUMN agent   text GENERATED ALWAYS AS (spec->'agent'->>'kind') STORED,
  ADD COLUMN purpose text GENERATED ALWAYS AS (coalesce(spec->>'purpose', 'work')) STORED;
CREATE INDEX task_seat_live ON task (tenant_id, owner, agent) WHERE auth = 'subscription' AND terminal_at IS NULL;

-- Runner-reported fact, written by ingest in the poll's UPDATE (next to runner_seen_at).
ALTER TABLE attempt
  ADD COLUMN signed_in            bool NOT NULL DEFAULT false,
  ADD COLUMN signed_in_changed_at timestamptz;

-- Compliance switch, per tenant per vendor. Enabling Claude requires an attestation row (CHECK below).
CREATE TABLE tenant_subscription (
  tenant_id     text NOT NULL REFERENCES tenant,
  agent         text NOT NULL,
  enabled       bool NOT NULL DEFAULT false,
  allow_batch   bool NOT NULL DEFAULT false,
  attested_by   text,                 -- admin who attested the vendor term the profile names (Anthropic Commercial Terms)
  attested_at   timestamptz,
  terms_version text,
  PRIMARY KEY (tenant_id, agent),
  CHECK (NOT (enabled AND agent = 'claude_code') OR attested_at IS NOT NULL)
);

-- What the owner has been shown and accepted. A new disclosure_version in the profile invalidates every row.
CREATE TABLE seat_consent (
  tenant_id          text NOT NULL REFERENCES tenant,
  owner              text NOT NULL,
  agent              text NOT NULL,
  disclosure_version text NOT NULL,
  consented_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, owner, agent)
);

-- The stored credential. One row per seat, never for claude_code (CHECK). `sealed` is opaque: AES-256-GCM under a
-- per-write DEK, DEK wrapped by the KMS key, AAD = tenant|owner|agent|generation. Revoke sets sealed/wrapped_dek NULL (crypto-shred).
CREATE TABLE seat_credential (
  tenant_id    text NOT NULL REFERENCES tenant,
  owner        text NOT NULL,
  agent        text NOT NULL CHECK (agent <> 'claude_code'),
  state        text NOT NULL CHECK (state IN ('connected', 'expired', 'revoked')),
  generation   int  NOT NULL DEFAULT 0,
  kek_id       text,
  wrapped_dek  bytea,
  nonce        bytea,
  sealed       bytea,
  hint         text,                  -- last four characters of a pasted key
  expires_hint timestamptz,
  connected_at timestamptz,
  last_used_at timestamptz,           -- set on checkout
  PRIMARY KEY (tenant_id, owner, agent),
  CHECK ((state = 'revoked') = (sealed IS NULL))  -- expired keeps the blob: a transient 401 must not destroy a good login
);

-- Who holds a rotating credential's baton. Freed by the holder attempt getting an outcome, never by an explicit release.
CREATE TABLE seat_lease (
  tenant_id  text NOT NULL,
  owner      text NOT NULL,
  agent      text NOT NULL,
  task_id    text NOT NULL REFERENCES task,
  attempt_no int  NOT NULL,
  taken_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, owner, agent),
  FOREIGN KEY (task_id, attempt_no) REFERENCES attempt
);

-- Append-only. Never holds material: generation numbers, sizes, reason codes, the task and attempt that acted.
CREATE TABLE credential_audit (
  id         bigserial PRIMARY KEY,
  tenant_id  text NOT NULL,
  owner      text NOT NULL,
  agent      text NOT NULL,
  action     text NOT NULL,           -- deposited | enrolled | checked_out | checked_in | stale_checkin | expired | revoked | denied
  task_id    text,
  attempt_no int,
  actor      text,                    -- for revoke: who asked
  detail     jsonb NOT NULL DEFAULT '{}',
  at         timestamptz NOT NULL DEFAULT now()
);

-- Same pattern as attach_ticket: API mints, hash only, single use. The browser redeems it at the broker.
CREATE TABLE deposit_ticket (
  ticket_sha256 text PRIMARY KEY,
  tenant_id     text NOT NULL,
  owner         text NOT NULL,
  agent         text NOT NULL,
  expires_at    timestamptz NOT NULL,   -- 5 minutes
  used_at       timestamptz
);

-- The API's way to ask the broker to act, as intent rows plus NOTIFY seat_intent (the existing pattern).
CREATE TABLE seat_intent (
  id         bigserial PRIMARY KEY,
  tenant_id  text NOT NULL,
  owner      text NOT NULL,
  agent      text NOT NULL,
  kind       text NOT NULL CHECK (kind IN ('revoke')),
  requested_by text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- What the API and the app may read: no blob, no wrapped key.
CREATE VIEW seat_status AS
  SELECT tenant_id, owner, agent, state, generation, hint, expires_hint, connected_at, last_used_at FROM seat_credential;

-- The gateway scales to zero when no gateway-mode session is live.
CREATE OR REPLACE VIEW keda_active_attempts AS
  SELECT count(*)::int AS n FROM attempt a JOIN task t ON t.id = a.task_id
  WHERE a.outcome IS NULL AND coalesce(t.auth, 'gateway') = 'gateway';

DO $$ BEGIN CREATE ROLE aidlc_broker LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;

GRANT SELECT ON seat_status, tenant_subscription, seat_consent, credential_audit TO aidlc_api;
GRANT INSERT, UPDATE ON seat_consent, tenant_subscription TO aidlc_api;
GRANT INSERT ON deposit_ticket, seat_intent TO aidlc_api;
GRANT USAGE ON SEQUENCE seat_intent_id_seq TO aidlc_api;
GRANT UPDATE (signed_in, signed_in_changed_at) ON attempt TO aidlc_api;            -- ingest, from the poll
GRANT SELECT ON task, attempt, tenant_subscription TO aidlc_broker;                -- liveness and sandbox binding, nothing more
GRANT SELECT, INSERT, UPDATE ON seat_credential, seat_lease TO aidlc_broker;
GRANT SELECT, UPDATE (used_at) ON deposit_ticket TO aidlc_broker;
GRANT SELECT, DELETE ON seat_intent TO aidlc_broker;
GRANT INSERT ON credential_audit TO aidlc_broker;
GRANT USAGE ON SEQUENCE credential_audit_id_seq TO aidlc_broker;
-- The reconciler and attach get no grant on any of this; the attach terminal relays bytes it never stores.
