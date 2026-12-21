-- Durable workflow engine schema. All time comparisons use the database clock
-- (now()); workers never pass their own timestamps for scheduling.

CREATE TABLE IF NOT EXISTS workflows (
  id            text PRIMARY KEY,
  type          text NOT NULL,
  status        text NOT NULL DEFAULT 'running',  -- running | completed | failed
  input         jsonb,
  result        jsonb,
  error         text,
  last_error    text,                             -- e.g. parked non-determinism
  sticky_worker text,                             -- worker holding the cached state
  next_seq      bigint NOT NULL DEFAULT 1,        -- next history seq to allocate
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Append-only event log, one history per workflow id.
CREATE TABLE IF NOT EXISTS workflow_events (
  workflow_id text   NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  seq         bigint NOT NULL,
  type        text   NOT NULL,
  payload     jsonb  NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workflow_id, seq)
);

-- One pending decision ("replay me") per workflow; upserts coalesce.
CREATE TABLE IF NOT EXISTS decision_tasks (
  workflow_id   text PRIMARY KEY REFERENCES workflows(id) ON DELETE CASCADE,
  available_at  timestamptz NOT NULL DEFAULT now(),
  lease_until   timestamptz,
  lease_token   text,
  sticky_worker text,
  sticky_until  timestamptz,
  attempt       int NOT NULL DEFAULT 0,
  created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS decision_tasks_poll ON decision_tasks (available_at, lease_until);

-- Activity queue: leased with SKIP LOCKED, re-delivered when the lease expires.
CREATE TABLE IF NOT EXISTS activity_tasks (
  id            bigserial PRIMARY KEY,
  workflow_id   text NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  activity_id   text NOT NULL,
  name          text NOT NULL,
  input         jsonb,
  idem_key      text NOT NULL,
  attempt       int  NOT NULL DEFAULT 0,          -- attempts started so far
  max_attempts  int  NOT NULL,
  initial_ms    bigint NOT NULL,
  backoff_coeff float8 NOT NULL,
  max_ms        bigint NOT NULL,
  available_at  timestamptz NOT NULL DEFAULT now(),
  lease_until   timestamptz,
  lease_token   text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (workflow_id, activity_id)                -- a re-run decision never double-schedules
);
CREATE INDEX IF NOT EXISTS activity_tasks_poll ON activity_tasks (available_at, lease_until);

-- Durable timers, fired on the database clock.
CREATE TABLE IF NOT EXISTS timers (
  id          bigserial PRIMARY KEY,
  workflow_id text NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  timer_id    text NOT NULL,
  fire_at     timestamptz NOT NULL,
  lease_until timestamptz,
  UNIQUE (workflow_id, timer_id)
);
CREATE INDEX IF NOT EXISTS timers_poll ON timers (fire_at, lease_until);

-- Idempotency claims: one terminal outcome per (workflow, activity, key),
-- regardless of attempt or how many times the task was delivered. The claim
-- row, the activity's effects and the ActivityCompleted event commit in ONE
-- transaction, so a crash or duplicate anywhere leaves either everything or
-- nothing.
CREATE TABLE IF NOT EXISTS idempotency (
  workflow_id text NOT NULL,
  activity_id text NOT NULL,
  idem_key    text NOT NULL,
  outcome     text NOT NULL,                       -- completed | failed
  result      jsonb,
  error       text,
  attempt     int,
  worker      text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workflow_id, activity_id, idem_key)
);

-- Side-effect recorder used by activities and the chaos suite. effect_key is
-- deliberately NOT unique: duplicates must be prevented by the engine, and the
-- chaos suite counts rows per key to prove that.
CREATE TABLE IF NOT EXISTS effects (
  id          bigserial PRIMARY KEY,
  effect_key  text NOT NULL,
  workflow_id text,
  activity_id text,
  attempt     int,
  worker      text,
  payload     jsonb,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS effects_key ON effects (effect_key);
