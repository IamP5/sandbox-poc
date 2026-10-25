-- Interactive-session schema. Replaces `attempt` and `attempt_report` of db/schema.sql; `run`, `tenant`
-- (plus columns below) and `event` (plus columns) stay. One writer process per column, enforced by role:
--   aidlc_api        run, task(insert, cancel_requested_at, close_requested_at), turn(insert, interrupt_requested_at,
--                    ingest columns), event, runner_presence, terminal_ticket(insert)   [public API + sandbox ingest]
--   aidlc_reconciler sandbox(all), task(phase, phase_reason, terminal_at), turn(published_sha, published_at)
--   aidlc_attach     terminal, terminal_lease, terminal_audit, terminal_ticket(used_at)  [dispatch-attach]
--   aidlc_keda       SELECT on keda_live_sandboxes only

ALTER TABLE tenant
  ADD COLUMN backend            text   NOT NULL DEFAULT 'opensandbox' CHECK (backend IN ('opensandbox', 'k8s_job')),
  ADD COLUMN max_live_sandboxes int    NOT NULL DEFAULT 10,       -- admission quota (the DB is the queue)
  ADD COLUMN terminal_control   boolean NOT NULL DEFAULT false,   -- may this tenant's app request control tickets
  ADD COLUMN own_key_agents     text[] NOT NULL DEFAULT '{}';     -- agents allowed to put a vendor key in a sandbox ('kiro')

ALTER TABLE task
  ADD COLUMN close_requested_at timestamptz;                      -- api-owned, set once. Graceful: finish, publish, stop.
-- task.phase (reconciler-owned): queued | starting | running | idle | closing | succeeded | failed | timed_out | cancelled
-- task.spec (immutable) now carries SessionSpec: mode oneshot|interactive, idle_timeout_s, turn_timeout_s, max_turns.

-- A sandbox is a disposable lease on a box. A task has 1..max_attempts of them over time, never two alive.
CREATE TABLE sandbox (
  task_id            text NOT NULL REFERENCES task,
  gen                int  NOT NULL CHECK (gen >= 1),
  backend            text NOT NULL,           -- copied from tenant at insert, never changes
  provider_id        text,                    -- OpenSandbox-generated id; SET ONCE by CAS (see claim protocol)
  claim_attempted_at timestamptz,             -- write-ahead fence for provider create; CAS, see try_fence()
  started_runner_at  timestamptz,             -- StartRunner succeeded once; runner staleness counts from here
  deadline_at        timestamptz NOT NULL,    -- hard end of this lease (session wall clock)
  phase              text,                    -- last observed SandboxPhase; NULL = never observed
  terminate_reason   text,                    -- set before the provider is told to stop, once
  outcome            jsonb,                   -- SandboxOutcome, set once
  created_at         timestamptz NOT NULL DEFAULT now(),
  finished_at        timestamptz,
  PRIMARY KEY (task_id, gen)
);
CREATE UNIQUE INDEX sandbox_one_live ON sandbox (task_id) WHERE outcome IS NULL;      -- invariant I1 in the schema
CREATE UNIQUE INDEX sandbox_provider_id ON sandbox (provider_id) WHERE provider_id IS NOT NULL;

-- A turn is one instruction and the unit of publish. Turn 1 exists from run creation (oneshot = interactive that
-- closes after turn 1). Follow-ups come from the API; `checkpoint` turns (hand edits found at drain) from ingest.
CREATE TABLE turn (
  task_id        text NOT NULL REFERENCES task,
  turn_no        int  NOT NULL CHECK (turn_no >= 1),
  kind           text NOT NULL CHECK (kind IN ('agent', 'checkpoint')),
  instruction    text NOT NULL,
  created_by     text NOT NULL,                -- X-Aidlc-User, or 'runner' for checkpoint
  idempotency_key text,                        -- follow-ups: UNIQUE (task_id, idempotency_key)
  request_sha256 text,
  created_at     timestamptz NOT NULL DEFAULT now(),
  interrupt_requested_at timestamptz,          -- api-owned, set once
  -- ingest-owned
  started_gen    int,                          -- the sandbox gen whose runner took it; re-offered when a newer gen polls
  started_at     timestamptz,
  report         jsonb,                        -- TurnReport (patch included); set once, replay with same body is a no-op
  finished_at    timestamptz,
  -- reconciler-owned
  published_sha  text,                         -- set once
  published_at   timestamptz,
  PRIMARY KEY (task_id, turn_no),
  UNIQUE (task_id, idempotency_key)
);
-- Turn state is DERIVED (domain.turn_state): pending | running | succeeded | failed | capped | interrupted | timed_out,
-- plus published = published_sha IS NOT NULL. No state column to keep in sync.
CREATE UNIQUE INDEX turn_one_checkpoint_per_gen ON turn (task_id, started_gen) WHERE kind = 'checkpoint';

CREATE TABLE runner_presence (                 -- ingest-owned, upserted on every /sync
  task_id      text NOT NULL,
  gen          int  NOT NULL,
  last_seen_at timestamptz NOT NULL,
  drain_sent_at timestamptz,                   -- first time /sync answered `drain`; the drain timeout counts from here
  drained_at   timestamptz,                    -- runner said bye after its checkpoint
  PRIMARY KEY (task_id, gen)
);

ALTER TABLE event ADD COLUMN gen int NOT NULL DEFAULT 1, ADD COLUMN turn_no int;
-- UNIQUE (task_id, attempt_no, seq) becomes UNIQUE (task_id, gen, seq): seq restarts per sandbox gen.

-- Terminal. All attach-owned except tickets, which the API mints.
CREATE TABLE terminal_ticket (
  token_sha256 text PRIMARY KEY,               -- the ticket itself is shown once
  task_id      text NOT NULL REFERENCES task,
  user_id      text NOT NULL,
  mode         text NOT NULL CHECK (mode IN ('view', 'control')),
  takeover     boolean NOT NULL DEFAULT false,
  expires_at   timestamptz NOT NULL,           -- now() + 30 s
  used_at      timestamptz                     -- attach sets once: single use
);
CREATE TABLE terminal (                         -- one shared PTY per (task, gen); id minted by execd, stored by CAS
  task_id text NOT NULL, gen int NOT NULL, pty_id text NOT NULL,
  PRIMARY KEY (task_id, gen)
);
CREATE TABLE terminal_lease (                   -- controller exclusivity. One row per task.
  task_id     text PRIMARY KEY,
  gen         int  NOT NULL,
  holder      text NOT NULL,
  holder_conn text NOT NULL,                    -- attach-process-unique connection id
  since       timestamptz NOT NULL,
  renewed_at  timestamptz NOT NULL,             -- attach renews every 10 s; expired after 30 s
  last_input_at timestamptz                     -- counts as activity for the idle timer
);
CREATE TABLE terminal_audit (                   -- append-only
  id      bigserial PRIMARY KEY,
  task_id text NOT NULL, gen int NOT NULL, user_id text NOT NULL,
  kind    text NOT NULL,                        -- attach_view|attach_control|detach|takeover|denied|input
  detail  jsonb NOT NULL DEFAULT '{}',          -- 'input': {"line": "...", "n": bytes}, capped per row
  ts      timestamptz NOT NULL DEFAULT now()
);

CREATE VIEW keda_live_sandboxes AS SELECT count(*)::int AS n FROM sandbox WHERE outcome IS NULL;

-- Notifications (payload = task_id): task_changed (api: run/turn/close/cancel/interrupt; ingest: report, bye),
-- task_status (reconciler: phase change; attach: lease change), task_events (ingest: events), turn_ready (api: new turn,
-- wakes long-polling /sync in the same process).

DO $$ BEGIN CREATE ROLE aidlc_attach LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
GRANT SELECT ON sandbox, turn, runner_presence, terminal, terminal_lease TO aidlc_api, aidlc_reconciler, aidlc_attach;
GRANT SELECT ON task, tenant, terminal_ticket TO aidlc_attach;
GRANT INSERT ON turn, terminal_ticket TO aidlc_api;
GRANT UPDATE (interrupt_requested_at, started_gen, started_at, report, finished_at) ON turn TO aidlc_api;
GRANT UPDATE (close_requested_at, cancel_requested_at) ON task TO aidlc_api;
GRANT INSERT, UPDATE ON runner_presence TO aidlc_api;
GRANT INSERT, UPDATE ON sandbox TO aidlc_reconciler;
GRANT UPDATE (published_sha, published_at) ON turn TO aidlc_reconciler;
GRANT INSERT, UPDATE, DELETE ON terminal, terminal_lease TO aidlc_attach;
GRANT UPDATE (used_at) ON terminal_ticket TO aidlc_attach;
GRANT INSERT ON terminal_audit TO aidlc_attach;
GRANT USAGE ON SEQUENCE terminal_audit_id_seq TO aidlc_attach;
GRANT SELECT ON keda_live_sandboxes TO aidlc_keda;
