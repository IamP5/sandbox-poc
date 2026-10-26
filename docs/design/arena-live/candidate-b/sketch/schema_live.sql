-- Candidate B: new and changed schema for live sessions. Applies on top of db/schema.sql.
-- Writers: every new table is written by aidlc_api only (the gateway lives in dispatch-api; its runner link is
-- ingest). Column ownership inside aidlc_api follows the existing split: the public side writes intent (turns,
-- steers, settings, rules, the lease, tickets, an answer); the ingest side writes what the runner reported.

-- turn: an ACP prompt is a turn ---------------------------------------------------------------------------
ALTER TABLE turn ADD COLUMN prompt jsonb NOT NULL DEFAULT '[]';     -- ACP ContentBlock[]; instruction = its text
ALTER TABLE turn ADD COLUMN source text NOT NULL DEFAULT 'api'
  CHECK (source IN ('api', 'acp', 'steer'));                          -- steer = a promoted, never-applied steer
ALTER TABLE turn ADD COLUMN cancel_requested_at timestamptz;          -- api, set once: session/cancel
GRANT UPDATE (cancel_requested_at) ON turn TO aidlc_api;

-- attempt: the runner link --------------------------------------------------------------------------------
ALTER TABLE attempt ADD COLUMN runner_conn text;                     -- ingest: the live socket; a newer hello wins
ALTER TABLE attempt ADD COLUMN agent_caps jsonb;                     -- ingest: LiveCaps from the runner's hello
GRANT UPDATE (runner_conn, agent_caps) ON attempt TO aidlc_api;

-- event: unchanged. New `type` values: "acp:<sessionUpdate>" (data = the ACP update, redacted in the sandbox) and
-- the lifecycle types. Replay orders by (attempt_no, seq), which the existing unique index serves.

-- agent requests: permission prompts and questions -----------------------------------------------------
CREATE TABLE agent_request (               -- ingest inserts; resolved_* set once by CAS (driver answer or policy)
  task_id      text NOT NULL,
  attempt_no   int  NOT NULL,
  request_key  text NOT NULL,              -- the runner's JSON-RPC id: "<turn_no>:<n>"
  turn_no      int  NOT NULL,
  kind         text NOT NULL CHECK (kind IN ('permission', 'elicitation')),
  body         jsonb NOT NULL,             -- ACP params verbatim (toolCall, options | form schema), redacted
  tool_name    text,                       -- the adapter's tool name, for allow-always rules
  requested_at timestamptz NOT NULL DEFAULT now(),
  resolved_at  timestamptz,
  decision     jsonb,                      -- Decision: ACP outcome, option kind, reason
  via          text CHECK (via IN ('driver', 'rule', 'policy', 'timeout', 'cancelled')),
  actor        text,                       -- the person, when via = 'driver'
  PRIMARY KEY (task_id, attempt_no, request_key),
  FOREIGN KEY (task_id, attempt_no) REFERENCES attempt,
  CHECK ((resolved_at IS NULL) = (decision IS NULL) AND (resolved_at IS NULL) = (via IS NULL)),
  CHECK (via IS DISTINCT FROM 'driver' OR actor IS NOT NULL)   -- every human answer is attributable
);
CREATE INDEX agent_request_open ON agent_request (task_id) WHERE resolved_at IS NULL;
-- "pending" is derived: resolved_at IS NULL AND the attempt has no outcome. A lost sandbox writes nothing here.

-- steers: text sent into the running turn ----------------------------------------------------------------
CREATE TABLE steer (                       -- api inserts; ingest sets applied_at
  task_id         text NOT NULL REFERENCES task,
  steer_no        int  NOT NULL,
  turn_no         int  NOT NULL,
  content         jsonb NOT NULL,
  actor           text NOT NULL,
  idempotency_key text NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  applied_at      timestamptz,
  PRIMARY KEY (task_id, steer_no),
  UNIQUE (task_id, idempotency_key),
  FOREIGN KEY (task_id, turn_no) REFERENCES turn
);
-- A steer never applied before its turn finished becomes a turn with source='steer' and
-- idempotency_key 'steer:<steer_no>' (the existing UNIQUE (task_id, idempotency_key) makes that insert-once).

-- settings: mode and model, as desired-state revisions --------------------------------------------------
CREATE TABLE session_setting (             -- api, append-only; the newest rev wins
  task_id    text NOT NULL REFERENCES task,
  rev        int  NOT NULL CHECK (rev >= 1),
  mode       text CHECK (mode IN ('plan', 'ask', 'auto')),
  model      text,
  actor      text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, rev)
);

CREATE TABLE allow_rule (                  -- api: allow-always answers, so a retried attempt does not ask again
  task_id     text NOT NULL REFERENCES task,
  tool_name   text NOT NULL,
  option_hint text NOT NULL,
  actor       text NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, tool_name)
);

-- the driver: one connection drives a task -------------------------------------------------------------
CREATE TABLE driver_lease (                -- api (gateway): same shape and code path as terminal_lease
  task_id     text PRIMARY KEY REFERENCES task,
  conn_id     text NOT NULL,
  actor       text NOT NULL,
  lease_until timestamptz NOT NULL
);

CREATE TABLE driver_audit (                -- api, append-only; prompts and answers are their own rows already
  id         bigserial PRIMARY KEY,
  task_id    text NOT NULL,
  actor      text NOT NULL,
  role       text NOT NULL CHECK (role IN ('driver', 'watcher')),
  action     text NOT NULL,                -- attached | detached | denied | took_over | evicted
  detail     jsonb NOT NULL DEFAULT '{}',  -- client name and version, counts of prompts, answers, cancels
  at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE acp_ticket (                  -- api INSERT and UPDATE used_at (both in the gateway). Single use, 60 s
  ticket_sha256 text PRIMARY KEY,
  tenant_id     text NOT NULL REFERENCES tenant,
  actor         text NOT NULL,
  role          text NOT NULL CHECK (role IN ('driver', 'watcher')),
  takeover      bool NOT NULL DEFAULT false,
  expires_at    timestamptz NOT NULL,
  used_at       timestamptz
);

GRANT SELECT, INSERT, UPDATE ON agent_request, steer, driver_lease, acp_ticket TO aidlc_api;
GRANT SELECT, INSERT ON session_setting, allow_rule, driver_audit TO aidlc_api;
GRANT DELETE ON driver_lease TO aidlc_api;
GRANT USAGE ON SEQUENCE driver_audit_id_seq TO aidlc_api;
GRANT SELECT ON agent_request, steer, session_setting, driver_lease TO aidlc_reconciler;  -- decide() reads them

-- Notifications, payload = task_id unless noted:
--   attempt_inbox  (existing) api: prompt, cancel, steer, setting, answer, rule -> the home replica re-projects
--   task_events    (existing) ingest, after a log commit -> other replicas re-read; SSE pushes
--   acp_live       ingest, payload "<task>|<attempt>:<seq>|<frame json if < 7.5 KB>" -> other replicas fan out now
--   driver_lease   api, "<task_id>:<conn_id>" of the evicted driver -> its replica cancels its requests, sends role
