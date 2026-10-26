-- Candidate C: schema changes to db/schema.sql. Shown as the final DDL for the changed objects.
-- Nothing here stores the live log, a delta, or a pending request's liveness. Those live in the runner.
--
-- Writers after the change:
--   aidlc_api         + config_change (INSERT)
--   aidlc_attach      control_lease (was terminal_lease), control_audit (was terminal_audit), attach_ticket (UPDATE used_at)
--   everything else unchanged. event gains new `type` values only (approval.*, user.steer, session.config).

-- The session's desired mode and model. Insert-only: rev n+1 under the task row lock, so concurrent PUTs serialize.
-- domain.current_config folds it over rev 0 (the spec). Survives every attempt: a retried runner polls with rev 0
-- and directive_for hands it the latest Configure.
CREATE TABLE config_change (
  task_id    text NOT NULL REFERENCES task,
  rev        int  NOT NULL CHECK (rev >= 1),
  mode       text CHECK (mode IN ('auto', 'ask', 'plan')),  -- NULL = unchanged
  model      text,                                           -- NULL = unchanged
  actor      text NOT NULL,                                  -- verified person; audit of who switched what
  idempotency_key text NOT NULL,
  at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, rev),
  UNIQUE (task_id, idempotency_key),
  CHECK (mode IS NOT NULL OR model IS NOT NULL)
);

-- One controller per task per channel. 'terminal' is the existing PTY lease, unchanged in behaviour.
-- 'session' is the agent's driver. epoch comes from a global sequence on every take (takeover included), so it
-- only grows, even across a release that deletes the row. The runner refuses DRIVE frames whose relay token
-- carries a lower epoch than the highest it has seen: a fencing token, so an evicted tab's in-flight frame
-- cannot land after the takeover even if attach's eviction NOTIFY is late.
CREATE SEQUENCE control_epoch;
CREATE TABLE control_lease (               -- attach
  task_id     text NOT NULL,
  channel     text NOT NULL CHECK (channel IN ('terminal', 'session')),
  conn_id     text NOT NULL,
  actor       text NOT NULL,
  epoch       bigint NOT NULL DEFAULT nextval('control_epoch'),
  lease_until timestamptz NOT NULL,
  PRIMARY KEY (task_id, channel)
);

CREATE TABLE control_audit (               -- attach, append-only. Never keystrokes, never steer text
  id         bigserial PRIMARY KEY,
  task_id    text NOT NULL,
  attempt_no int  NOT NULL,
  channel    text NOT NULL CHECK (channel IN ('terminal', 'session')),
  actor      text NOT NULL,
  mode       text NOT NULL,                -- control | view | drive | watch
  action     text NOT NULL CHECK (action IN ('attached', 'detached', 'denied', 'took_over', 'evicted',
                                             'answered', 'interrupted', 'steered')),
  detail     jsonb NOT NULL DEFAULT '{}',  -- answered: {request_id, decision}; steered: {turn_no, chars};
                                           -- detached: {frames, dropped_frames} or the terminal's byte counts
  at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX control_audit_task ON control_audit (task_id, id);

-- Tickets: two more modes. drive/watch tickets are redeemed at /v1/session (app) or /s/<task>/session (link origin).
ALTER TABLE attach_ticket DROP CONSTRAINT attach_ticket_mode_check;
ALTER TABLE attach_ticket ADD CONSTRAINT attach_ticket_mode_check CHECK (mode IN ('control', 'view', 'drive', 'watch'));

-- Grants
GRANT SELECT ON config_change, control_lease TO aidlc_api, aidlc_reconciler;
GRANT INSERT ON config_change TO aidlc_api;
GRANT SELECT ON task, attempt, attach_ticket, control_lease TO aidlc_attach;
GRANT INSERT, UPDATE, DELETE ON control_lease TO aidlc_attach;
GRANT USAGE ON SEQUENCE control_epoch TO aidlc_attach;
GRANT INSERT ON control_audit TO aidlc_attach;
GRANT USAGE ON SEQUENCE control_audit_id_seq TO aidlc_attach;
GRANT SELECT ON control_audit TO aidlc_api;

-- Notifications (payload = task_id unless noted):
--   attempt_inbox   + api after a config_change insert   -> the parked poll answers Configure at once
--   control_lease   attach after a takeover, "<task>:<channel>:<conn_id>"  -> the evicted connection closes (4410)
