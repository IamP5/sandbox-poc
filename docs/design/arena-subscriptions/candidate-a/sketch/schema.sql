-- Delta to db/schema.sql. Column ownership stays the design: one writer process per column.
--   aidlc_api     run.owner (INSERT), task.resume_requested_at, connection (INSERT; UPDATE disclosure_version,
--                 acknowledged_at, revoke_requested_at), deposit_ticket (INSERT); ingest: turn_run.tries
--   aidlc_broker  connection (every other column), connection_secret (all), credential_audit (INSERT),
--                 deposit_ticket (UPDATE used_at)
-- Nobody but aidlc_broker can SELECT connection_secret. A test pins
--   has_table_privilege(r, 'connection_secret', 'SELECT') = false for r in (aidlc_api, aidlc_reconciler, aidlc_attach, aidlc_keda).

-- Tenant switches -----------------------------------------------------------------------------------------
ALTER TABLE tenant
  ADD COLUMN subscription_agents         text[] NOT NULL DEFAULT '{}',   -- off unless an admin lists the agent
  ADD COLUMN subscription_max_live       int    NOT NULL DEFAULT 3 CHECK (subscription_max_live BETWEEN 1 AND 20),
  ADD COLUMN anthropic_terms_accepted_at timestamptz,                    -- Commercial Terms, accepted by the company
  ADD COLUMN anthropic_terms_accepted_by text,
  ADD CONSTRAINT claude_needs_commercial_terms CHECK (
    NOT ('claude_code' = ANY (subscription_agents))
    OR (anthropic_terms_accepted_at IS NOT NULL AND anthropic_terms_accepted_by IS NOT NULL));

-- Who owns the work --------------------------------------------------------------------------------------
ALTER TABLE run  ADD COLUMN owner text NOT NULL DEFAULT 'app';  -- the principal that created the run; 'app' = no person
ALTER TABLE task ADD COLUMN resume_requested_at timestamptz;    -- api, overwritten: the latest resume request wins
ALTER TABLE turn_run ADD COLUMN tries int NOT NULL DEFAULT 1;   -- ingest: a blocked turn handed out again
ALTER TABLE attach_ticket ADD COLUMN plan text NOT NULL DEFAULT 'company',  -- attach re-runs authorize() at redeem
                          ADD COLUMN owner text NOT NULL DEFAULT 'app';

-- Connections ------------------------------------------------------------------------------------------
CREATE TABLE connection (                 -- one live row per (tenant, owner, agent); history stays
  id                       text PRIMARY KEY,                 -- ULID
  tenant_id                text NOT NULL REFERENCES tenant,
  owner                    text NOT NULL,                     -- the person; the only one whose tasks may use it
  agent                    text NOT NULL,                     -- an AgentKind with a subscription route
  disclosure_version       int  NOT NULL,                     -- api
  acknowledged_at          timestamptz NOT NULL,              -- api
  revoke_requested_at      timestamptz,                       -- api, set once
  state                    text NOT NULL DEFAULT 'consented', -- broker: consented|pending|active|needs_reconnect|revoked
  generation               int  NOT NULL DEFAULT 0,           -- broker: bumps with every new secret version
  holder_task_id           text,                              -- broker: CUSTODY lease holder (live while its attempt has no outcome)
  holder_attempt_no        int,
  expires_at               timestamptz,                       -- broker: known expiry of the stored refresh credential
  device_user_code         text,                              -- broker: shown to the user; not a secret (the device_code stays in memory)
  device_verification_uri  text,
  device_expires_at        timestamptz,
  last_issued_at           timestamptz,                       -- broker
  revoked_at               timestamptz,                       -- broker
  created_at               timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX connection_one_live ON connection (tenant_id, owner, agent) WHERE revoke_requested_at IS NULL;

CREATE TABLE connection_secret (          -- broker only. Latest generation only; DELETE is the shred
  connection_id text PRIMARY KEY REFERENCES connection,
  generation    int   NOT NULL,
  kek_id        text  NOT NULL,
  wrapped_dek   bytea NOT NULL,
  nonce         bytea NOT NULL,
  ciphertext    bytea NOT NULL,           -- AES-256-GCM; AAD = connection_id|tenant|owner|agent|generation
  updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE deposit_ticket (             -- api INSERT, broker UPDATE used_at. Single use, 5 minutes
  ticket_sha256 text PRIMARY KEY,
  connection_id text NOT NULL REFERENCES connection,
  expires_at    timestamptz NOT NULL,
  used_at       timestamptz
);

CREATE TABLE credential_audit (           -- broker, append-only. Never a value
  id            bigserial PRIMARY KEY,
  connection_id text NOT NULL,
  action        text NOT NULL,            -- connected|issued|checked_out|checked_in|refreshed|refresh_failed|rejected|revoked|shredded|denied
  task_id       text,
  attempt_no    int,
  generation    int,
  detail        jsonb NOT NULL DEFAULT '{}',
  at            timestamptz NOT NULL DEFAULT now()
);

-- KEDA: only company-plan sessions need the gateway up ------------------------------------------------------
CREATE OR REPLACE VIEW keda_active_attempts AS
  SELECT count(*)::int AS n
  FROM attempt a JOIN task t ON t.id = a.task_id
  WHERE a.outcome IS NULL AND coalesce(t.spec->'agent'->>'plan', 'company') = 'company';

-- Notifications added:
--   connection_changed  api (connect, revoke), broker (state change) -> broker wakes; SSE for /v1/me/connections

DO $$ BEGIN CREATE ROLE aidlc_broker LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;

GRANT SELECT ON tenant, run, task, attempt, connection TO aidlc_api;
GRANT INSERT ON connection, deposit_ticket TO aidlc_api;
GRANT UPDATE (disclosure_version, acknowledged_at, revoke_requested_at) ON connection TO aidlc_api;
GRANT UPDATE (resume_requested_at) ON task TO aidlc_api;
-- turn_run: aidlc_api already has INSERT, UPDATE (ingest), which covers the re-hand and tries.
GRANT SELECT ON credential_audit TO aidlc_api;                                  -- admin listing; holds no values

GRANT SELECT ON tenant, run, task, attempt, connection, connection_secret, deposit_ticket TO aidlc_broker;
GRANT INSERT, UPDATE, DELETE ON connection_secret TO aidlc_broker;
GRANT UPDATE (state, generation, holder_task_id, holder_attempt_no, expires_at, device_user_code,
              device_verification_uri, device_expires_at, last_issued_at, revoked_at) ON connection TO aidlc_broker;
GRANT UPDATE (used_at) ON deposit_ticket TO aidlc_broker;
GRANT INSERT ON credential_audit TO aidlc_broker;
GRANT USAGE ON SEQUENCE credential_audit_id_seq TO aidlc_broker;

GRANT SELECT ON run TO aidlc_attach;   -- authorize() at redeem needs the owner (ticket also carries it)
-- keda_active_attempts runs with its owner's rights, so aidlc_keda still needs SELECT on the view only.
