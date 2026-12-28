CREATE TABLE IF NOT EXISTS email_copilot.external_copilots (
  external_id TEXT PRIMARY KEY,
  remote_status TEXT,
  search_query TEXT,
  target_audience JSONB NOT NULL DEFAULT '{}'::jsonb,
  subscription_id TEXT,
  running_announced_at TIMESTAMPTZ,
  completed_announced_at TIMESTAMPTZ,
  remote_stopped_at TIMESTAMPTZ,
  last_seen_at TIMESTAMPTZ,
  last_status_poll_at TIMESTAMPTZ,
  scope_error JSONB,
  last_error JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS email_copilot.subscriptions (
  subscription_id TEXT PRIMARY KEY,
  plan_id TEXT,
  current_period_start TIMESTAMPTZ,
  current_period_end TIMESTAMPTZ,
  limits JSONB NOT NULL DEFAULT '{}'::jsonb,
  usage JSONB NOT NULL DEFAULT '{}'::jsonb,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS email_copilot_external_subscription_idx
  ON email_copilot.external_copilots (subscription_id);

CREATE TABLE IF NOT EXISTS email_copilot.child_copilots (
  child_id TEXT PRIMARY KEY,
  external_id TEXT NOT NULL REFERENCES email_copilot.external_copilots(external_id),
  scope_key TEXT NOT NULL,
  country_code TEXT NOT NULL,
  country_input TEXT,
  city TEXT,
  city_key TEXT,
  keyword TEXT NOT NULL,
  source_query TEXT NOT NULL,
  scheduling_group TEXT NOT NULL,
  m08_copilot_id TEXT,
  status TEXT NOT NULL DEFAULT 'pending',
  remote_paused BOOLEAN NOT NULL DEFAULT FALSE,
  lead_cursor JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (external_id, scope_key)
);

CREATE INDEX IF NOT EXISTS email_copilot_children_external_idx
  ON email_copilot.child_copilots (external_id, scope_key);

CREATE TABLE IF NOT EXISTS email_copilot.delivery_candidates (
  candidate_id UUID PRIMARY KEY,
  external_id TEXT NOT NULL REFERENCES email_copilot.external_copilots(external_id),
  child_id TEXT NOT NULL,
  business_id TEXT,
  email_id TEXT,
  dedupe_key TEXT NOT NULL,
  company_name TEXT NOT NULL,
  email TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'batched', 'acknowledged', 'held_partial')),
  batch_id UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (external_id, dedupe_key)
);

CREATE INDEX IF NOT EXISTS email_copilot_candidates_status_idx
  ON email_copilot.delivery_candidates (external_id, status, created_at);

CREATE TABLE IF NOT EXISTS email_copilot.delivery_batches (
  batch_id UUID PRIMARY KEY,
  external_id TEXT NOT NULL REFERENCES email_copilot.external_copilots(external_id),
  attempt INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL CHECK (status IN ('pending', 'acknowledged', 'partial', 'retry')),
  request_body JSONB NOT NULL,
  response_body JSONB,
  imported INTEGER,
  duplicates INTEGER,
  error JSONB,
  next_attempt_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  acknowledged_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS email_copilot_batches_due_idx
  ON email_copilot.delivery_batches (status, next_attempt_at);

CREATE TABLE IF NOT EXISTS email_copilot.anomalies (
  anomaly_id BIGSERIAL PRIMARY KEY,
  external_id TEXT,
  child_id TEXT,
  code TEXT NOT NULL,
  message TEXT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS email_copilot_anomalies_external_idx
  ON email_copilot.anomalies (external_id, anomaly_id DESC);

CREATE TABLE IF NOT EXISTS email_copilot.checkpoints (
  checkpoint_key TEXT PRIMARY KEY,
  cursor JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
