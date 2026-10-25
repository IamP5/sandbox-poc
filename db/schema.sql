-- Column ownership is part of the design: each column has one writer process,
-- enforced with one Postgres role per process.
--   aidlc_api        run, task (INSERT; UPDATE cancel_requested_at only); ingest tables
--   aidlc_reconciler attempt (all), task (UPDATE phase, phase_reason, terminal_at only)
--   aidlc_keda       SELECT on keda_active_attempts only

CREATE TABLE tenant (
  id            text PRIMARY KEY,
  token_sha256  text NOT NULL UNIQUE,     -- PoC bearer auth; prod uses OIDC
  kueue_queue   text NOT NULL,            -- LocalQueue name in the sandbox namespace
  max_timeout_s int  NOT NULL DEFAULT 7200
);

CREATE TABLE run (
  id              text PRIMARY KEY,       -- ULID
  tenant_id       text NOT NULL REFERENCES tenant,
  idempotency_key text NOT NULL,
  request_sha256  text NOT NULL,          -- canonical body hash; mismatch on replay -> 422
  labels          jsonb NOT NULL DEFAULT '{}',
  created_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE task (
  id                  text PRIMARY KEY,   -- ULID, lowercase
  run_id              text NOT NULL REFERENCES run,
  tenant_id           text NOT NULL REFERENCES tenant,
  key                 text NOT NULL,
  spec                jsonb NOT NULL,     -- TaskSpec, immutable
  cancel_requested_at timestamptz,        -- api-owned, set once
  phase               text NOT NULL DEFAULT 'queued',  -- reconciler-owned
  phase_reason        text NOT NULL DEFAULT '',
  terminal_at         timestamptz,
  created_at          timestamptz NOT NULL DEFAULT now(),
  UNIQUE (run_id, key)
);
CREATE INDEX task_nonterminal ON task (created_at) WHERE terminal_at IS NULL;

CREATE TABLE attempt (                    -- reconciler-owned
  task_id          text NOT NULL REFERENCES task,
  attempt_no       int  NOT NULL CHECK (attempt_no >= 1),
  phase            text,                  -- SandboxPhase; NULL = inserted, never observed
  terminate_reason text,
  outcome          jsonb,                 -- Outcome; set once
  published_sha    text,                  -- set once
  created_at       timestamptz NOT NULL DEFAULT now(),
  finished_at      timestamptz,
  PRIMARY KEY (task_id, attempt_no)
);

CREATE TABLE attempt_report (             -- ingest-owned; PUT is an idempotent upsert
  task_id     text NOT NULL,
  attempt_no  int  NOT NULL,
  report      jsonb NOT NULL,             -- RunnerReport
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, attempt_no)
);

CREATE TABLE event (                      -- ingest-owned, append-only
  id          bigserial PRIMARY KEY,      -- SSE id
  task_id     text NOT NULL,
  attempt_no  int  NOT NULL,
  seq         int  NOT NULL,              -- runner-assigned
  ts          timestamptz NOT NULL,
  type        text NOT NULL,
  data        jsonb NOT NULL,
  UNIQUE (task_id, attempt_no, seq)       -- ON CONFLICT DO NOTHING: batch retries are free
);

-- The one contract KEDA depends on.
CREATE VIEW keda_active_attempts AS
  SELECT count(*)::int AS n FROM attempt WHERE outcome IS NULL;

-- Notifications, payload = task_id:
--   task_changed  api, after run insert or cancel   -> reconciler wakes
--   task_status   reconciler, after a phase change   -> SSE pushes a state snapshot
--   task_events   ingest, after event insert         -> SSE pushes new events

DO $$ BEGIN
  CREATE ROLE aidlc_api LOGIN;
  CREATE ROLE aidlc_reconciler LOGIN;
  CREATE ROLE aidlc_keda LOGIN;
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

GRANT SELECT ON tenant, run, task, attempt, attempt_report, event TO aidlc_api, aidlc_reconciler;
GRANT INSERT ON run, task TO aidlc_api;
GRANT UPDATE (cancel_requested_at) ON task TO aidlc_api;
GRANT INSERT, UPDATE ON attempt_report TO aidlc_api;
GRANT INSERT ON event TO aidlc_api;
GRANT USAGE ON SEQUENCE event_id_seq TO aidlc_api;
GRANT INSERT, UPDATE ON attempt TO aidlc_reconciler;
GRANT UPDATE (phase, phase_reason, terminal_at) ON task TO aidlc_reconciler;
GRANT SELECT ON keda_active_attempts TO aidlc_keda;
