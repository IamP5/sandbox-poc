-- Postgres ledger. Sole owner: dispatch-api (ledger.py). Nothing else writes these tables.

CREATE TABLE runs (
  run_id        text PRIMARY KEY,
  tenant        text NOT NULL,
  labels        jsonb NOT NULL DEFAULT '{}',
  created_by    text NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now()
  -- no state column: RunState is derived from tasks on read
);

CREATE TABLE idempotency_keys (
  tenant          text NOT NULL,
  key             text NOT NULL,
  request_sha256  bytea NOT NULL,
  run_id          text NOT NULL REFERENCES runs,
  created_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, key)
);

CREATE TYPE task_state AS ENUM
  ('queued','starting','running','succeeded','failed','timed_out','cancelled');

CREATE TABLE tasks (
  task_id          text PRIMARY KEY,
  run_id           text NOT NULL REFERENCES runs,
  tenant           text NOT NULL,
  key              text NOT NULL,
  profile          text NOT NULL,
  spec             jsonb NOT NULL,            -- TaskInput, immutable
  state            task_state NOT NULL,
  current_attempt  int NOT NULL DEFAULT 0,    -- 0 = never claimed
  next_attempt     int NOT NULL DEFAULT 1,    -- meaningful only while queued
  concurrency_key  text,
  queued_at        timestamptz NOT NULL,
  started_at       timestamptz,
  finished_at      timestamptz,
  outcome          jsonb,                      -- Outcome; set iff terminal
  UNIQUE (run_id, key),
  CHECK ((state IN ('succeeded','failed','timed_out','cancelled')) = (outcome IS NOT NULL))
);

-- At most one live task per (tenant, concurrency_key): the AIDLC Unit dedup.
CREATE UNIQUE INDEX tasks_concurrency_key_live ON tasks (tenant, concurrency_key)
  WHERE concurrency_key IS NOT NULL
    AND state IN ('queued','starting','running');

CREATE INDEX tasks_queued ON tasks (profile, queued_at) WHERE state = 'queued';

CREATE TABLE attempts (
  task_id        text NOT NULL REFERENCES tasks,
  attempt        int  NOT NULL,
  backend        text NOT NULL,          -- 'keda-job'
  workload_name  text NOT NULL,          -- Job name (KEDA-generated)
  workload_uid   text NOT NULL,          -- pod uid from TokenReview
  lease_sha256   bytea NOT NULL,
  claimed_at     timestamptz NOT NULL,
  deadline_at    timestamptz NOT NULL,
  last_seen_at   timestamptz NOT NULL,
  ended_at       timestamptz,
  end_reason     text,                   -- result | cancelled | deadline | lost:<exit reason> | lease_stale
  PRIMARY KEY (task_id, attempt),
  UNIQUE (workload_uid),                 -- one pod claims at most one attempt, ever
  UNIQUE (workload_name),                -- one Job hosts at most one attempt (backoffLimit 0)
  UNIQUE (lease_sha256)
);

CREATE TABLE events (
  id          bigserial PRIMARY KEY,     -- SSE id; global order
  run_id      text NOT NULL,
  task_id     text NOT NULL,
  attempt     int  NOT NULL,
  kind        text NOT NULL,             -- task.state | task.progress | task.log
  runner_seq  int,                       -- NULL for ledger-written state events
  ts          timestamptz NOT NULL,
  data        jsonb NOT NULL
);
CREATE UNIQUE INDEX events_runner_dedup ON events (task_id, attempt, runner_seq)
  WHERE runner_seq IS NOT NULL;
CREATE INDEX events_by_run ON events (run_id, id);
CREATE INDEX events_by_task ON events (task_id, id);

CREATE TABLE artifacts (
  task_id     text NOT NULL,
  attempt     int  NOT NULL,
  kind        text NOT NULL,             -- patch | transcript
  sha256      text NOT NULL,
  size_bytes  int  NOT NULL,
  body        bytea,                     -- PoC only; prod: object_key text, body NULL
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, attempt, kind),
  FOREIGN KEY (task_id, attempt) REFERENCES attempts
);
