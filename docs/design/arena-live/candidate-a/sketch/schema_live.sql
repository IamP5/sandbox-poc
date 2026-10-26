-- Live-session changes to db/schema.sql. One writer per column, as before.
--   aidlc_api (public API)  task.settings, task.settings_rev, turn.interrupt_requested_at, steer (INSERT),
--                           permission_answer, driver_lease, live_command
--   aidlc_api (ingest)      permission_request, steer.delivered_at/delivered_attempt, attempt.settings_applied_rev,
--                           event (unchanged: still the only inserter)
--   aidlc_attach            reads driver_lease; writes nothing new
-- The public API and ingest share role aidlc_api today; the column comments say which side writes.

ALTER TABLE task
  ADD COLUMN settings     jsonb NOT NULL DEFAULT '{"mode": "auto"}',  -- api: SessionSettings, set at create
  ADD COLUMN settings_rev int   NOT NULL DEFAULT 0;                   -- api: bumped by every Configure

ALTER TABLE attempt
  ADD COLUMN settings_applied_rev int NOT NULL DEFAULT -1;             -- ingest: from session.settings{applied}

ALTER TABLE turn
  ADD COLUMN interrupt_requested_at timestamptz;                       -- api, set once: bare interrupt of this turn

-- A message for the running turn. Not a turn: it lands in that turn's commit.
CREATE TABLE steer (
  task_id           text NOT NULL,
  steer_id          text NOT NULL,          -- the command id
  turn_no           int  NOT NULL,          -- running when accepted; delivered only while it runs
  text              text NOT NULL,
  actor             text NOT NULL,
  created_at        timestamptz NOT NULL DEFAULT now(),
  delivered_at      timestamptz,            -- ingest, set once
  delivered_attempt int,                    -- ingest, set once
  PRIMARY KEY (task_id, steer_id),
  FOREIGN KEY (task_id, turn_no) REFERENCES turn
);

-- What the agent is waiting on. A projection of request.opened / request.resolved, written in the same
-- transaction as those event rows. Pending = resolved_at IS NULL and the attempt has no outcome.
CREATE TABLE permission_request (
  task_id         text NOT NULL,
  attempt_no      int  NOT NULL,
  request_id      text NOT NULL,           -- runner-minted, unique per attempt
  kind            text NOT NULL CHECK (kind IN ('permission', 'question')),
  turn_no         int  NOT NULL,
  title           text NOT NULL,
  options         jsonb NOT NULL DEFAULT '[]',
  question_schema jsonb,
  opened_at       timestamptz NOT NULL,
  deadline        timestamptz,
  resolved_at     timestamptz,             -- set once
  resolution      jsonb,                   -- RequestResolved: outcome, by, answer_id, actor
  PRIMARY KEY (task_id, attempt_no, request_id),
  FOREIGN KEY (task_id, attempt_no) REFERENCES attempt
);
CREATE INDEX permission_request_open ON permission_request (task_id) WHERE resolved_at IS NULL;

-- The person's answer. The primary key is the request, so two tabs answering at once: the first insert wins,
-- the second gets already_answered. Append-only; together with live_command it is the answer audit.
CREATE TABLE permission_answer (
  task_id    text NOT NULL,
  attempt_no int  NOT NULL,
  request_id text NOT NULL,
  answer_id  text NOT NULL UNIQUE,         -- the command id
  decision   text NOT NULL CHECK (decision IN ('allow_once', 'allow_always', 'deny', 'answer')),
  reason     text NOT NULL DEFAULT '',
  answer     jsonb,                        -- question answers; redacted by nobody, so the UI warns before sending a secret
  actor      text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, attempt_no, request_id),
  FOREIGN KEY (task_id, attempt_no, request_id) REFERENCES permission_request
);

-- One person drives a task at a time. Per person, not per socket: the driver's own tabs and local client
-- share it. Same shape and takeover rule as terminal_lease, which stays per PTY connection.
CREATE TABLE driver_lease (
  task_id     text PRIMARY KEY REFERENCES task,
  actor       text NOT NULL,
  lease_until timestamptz NOT NULL
);

-- Every command a person sent, accepted or denied: the idempotency receipt and the audit. Never keystrokes of
-- the terminal (those stay counts in terminal_audit); a command's text is in turn/steer, not repeated here.
CREATE TABLE live_command (
  task_id     text NOT NULL REFERENCES task,
  command_id  text NOT NULL,               -- client ULID
  actor       text NOT NULL,
  client_id   text,                        -- which tab or local client
  kind        text NOT NULL,               -- send | interrupt | answer | configure | take_control | release_control
  receipt     jsonb NOT NULL,              -- Receipt, returned verbatim on a resend
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, command_id)
);

-- Notifications, payload = task_id unless stated:
--   task_live     ingest, per Delta frame; payload "<task_id> <attempt> <json>", at most 7 KB -> client sockets
--   driver_lease  api, after a lease changes hands -> client sockets (ControlFrame), attach (evict that
--                 person's terminal controller with 4410)
--   attempt_inbox api (any command), ingest (a projected row changed) -> the runner link recomputes

GRANT SELECT, UPDATE (settings, settings_rev) ON task TO aidlc_api;
GRANT UPDATE (settings_applied_rev) ON attempt TO aidlc_api;
GRANT UPDATE (interrupt_requested_at) ON turn TO aidlc_api;
GRANT SELECT, INSERT, UPDATE (delivered_at, delivered_attempt) ON steer TO aidlc_api;
GRANT SELECT, INSERT, UPDATE (resolved_at, resolution) ON permission_request TO aidlc_api;
GRANT SELECT, INSERT ON permission_answer TO aidlc_api;
GRANT SELECT, INSERT, UPDATE, DELETE ON driver_lease TO aidlc_api;
GRANT SELECT, INSERT ON live_command TO aidlc_api;
GRANT SELECT ON steer, permission_request, permission_answer, driver_lease TO aidlc_reconciler;
GRANT SELECT ON driver_lease TO aidlc_attach;
