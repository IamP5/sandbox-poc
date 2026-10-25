-- Postgres schema. Column ownership is part of the design: each column has exactly one
-- writer process. Enforced with separate DB roles (GRANT UPDATE (col, ...) per role).
--   api        : tenant (read), run, task (insert; UPDATE cancel_requested_at only)
--   reconciler : attempt (all), task (UPDATE phase, phase_reason, terminal_at only)
--   ingest     : event, attempt_report   (ingest runs inside the api process, separate role/pool)
--   keda       : SELECT on keda_active_attempts only

CREATE TABLE tenant (
  id                text PRIMARY KEY,
  kueue_queue       text NOT NULL,          -- LocalQueue name in the sandbox namespace
  sandbox_profile   text NOT NULL DEFAULT 'poc-runc',
  max_tasks_per_run int  NOT NULL DEFAULT 20,
  max_timeout_s     int  NOT NULL DEFAULT 7200
);

CREATE TABLE run (
  id               text PRIMARY KEY,               -- ULID
  tenant_id        text NOT NULL REFERENCES tenant,
  idempotency_key  text NOT NULL,
  request_sha256   bytea NOT NULL,                 -- canonical body hash; mismatch on replay -> 422
  labels           jsonb NOT NULL DEFAULT '{}',
  callback_url     text,
  created_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, idempotency_key)              -- request dedup
);

CREATE TABLE task (
  id                   text PRIMARY KEY,            -- ULID, lowercase
  run_id               text NOT NULL REFERENCES run,
  tenant_id            text NOT NULL REFERENCES tenant,
  key                  text NOT NULL,
  retry_of             text REFERENCES task,        -- manual retry lineage (new run, same key)
  spec                 jsonb NOT NULL,              -- TaskSpec, immutable
  cancel_requested_at  timestamptz,                 -- api-owned, set once (COALESCE)
  phase                text NOT NULL DEFAULT 'queued',  -- reconciler-owned
  phase_reason         text NOT NULL DEFAULT '',
  terminal_at          timestamptz,
  created_at           timestamptz NOT NULL DEFAULT now(),
  UNIQUE (run_id, key)
);
CREATE INDEX task_nonterminal ON task (tenant_id) WHERE terminal_at IS NULL;

CREATE TABLE attempt (                              -- reconciler-owned
  task_id          text NOT NULL REFERENCES task,
  attempt_no       int  NOT NULL CHECK (attempt_no >= 1),
  backend          text NOT NULL,                   -- 'k8s-job' | ...
  phase            text,                            -- SandboxPhase; NULL = inserted, never observed
  terminate_reason text,
  outcome          jsonb,                           -- Outcome; set once
  created_at       timestamptz NOT NULL DEFAULT now(),
  admitted_at      timestamptz,
  started_at       timestamptz,
  finished_at      timestamptz,
  PRIMARY KEY (task_id, attempt_no)                 -- sandbox-name dedup: name is derived from this key
);

CREATE TABLE attempt_report (                       -- ingest-owned; PUT is idempotent (upsert)
  task_id     text NOT NULL,
  attempt_no  int  NOT NULL,
  report      jsonb NOT NULL,                       -- RunnerReport
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, attempt_no)
);

CREATE TABLE event (                                -- ingest-owned, append-only
  task_id     text NOT NULL,
  attempt_no  int  NOT NULL,
  seq         int  NOT NULL,                        -- runner-assigned
  ts          timestamptz NOT NULL,
  type        text NOT NULL,
  data        jsonb NOT NULL,
  PRIMARY KEY (task_id, attempt_no, seq)            -- ON CONFLICT DO NOTHING: batch retries are free
);

-- The one contract KEDA depends on. A view, so schema refactors do not silently break scaling.
CREATE VIEW keda_active_attempts AS
  SELECT count(*)::int AS n FROM attempt WHERE outcome IS NULL;

-- Notifications (payload = task_id):
--   api        NOTIFY task_changed   after run insert / cancel     -> reconciler enqueues
--   reconciler NOTIFY task_status    after phase change            -> SSE hubs push a state snapshot
--   ingest     NOTIFY task_events    after event insert            -> SSE hubs push new events
