CREATE SCHEMA IF NOT EXISTS copilot_scheduler;

CREATE TABLE IF NOT EXISTS copilot_scheduler.schema_migrations (
  version TEXT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.copilots (
  copilot_id TEXT PRIMARY KEY CHECK (length(copilot_id) BETWEEN 1 AND 200),
  idempotency_key TEXT UNIQUE,
  name TEXT,
  country TEXT NOT NULL CHECK (length(btrim(country)) > 0),
  city TEXT,
  keyword TEXT NOT NULL CHECK (length(btrim(keyword)) > 0),
  completion_conditions JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL DEFAULT 'queued' CHECK (status IN (
    'queued', 'running', 'pausing', 'paused', 'waiting_for_resources',
    'waiting_for_dependencies', 'blocked', 'retrying', 'draining',
    'completed', 'failed', 'cancelled'
  )),
  user_paused BOOLEAN NOT NULL DEFAULT FALSE,
  pause_reason TEXT,
  cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
  external_completion_requested BOOLEAN NOT NULL DEFAULT FALSE,
  external_completion_requested_at TIMESTAMPTZ,
  completion_type TEXT CHECK (completion_type IN ('natural', 'external')),
  completion_reason TEXT,
  cumulative_discovery_ms BIGINT NOT NULL DEFAULT 0,
  current_window_started_at TIMESTAMPTZ,
  retry_after TIMESTAMPTZ,
  last_error JSONB,
  blocking_reason JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_copilots_status_idx
  ON copilot_scheduler.copilots (status, updated_at);
CREATE INDEX IF NOT EXISTS copilot_scheduler_copilots_scope_idx
  ON copilot_scheduler.copilots (lower(country), lower(COALESCE(city, '')), lower(keyword));

CREATE TABLE IF NOT EXISTS copilot_scheduler.scheduling_queue (
  copilot_id TEXT PRIMARY KEY REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  position BIGINT NOT NULL UNIQUE,
  enqueued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_queue_position_idx
  ON copilot_scheduler.scheduling_queue (position);

CREATE TABLE IF NOT EXISTS copilot_scheduler.scheduling_leases (
  lease_id UUID PRIMARY KEY,
  slot_key TEXT NOT NULL,
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  owner_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('active', 'releasing', 'released', 'expired')),
  resources JSONB NOT NULL DEFAULT '{}'::jsonb,
  lease_expires_at TIMESTAMPTZ NOT NULL,
  quantum_started_at TIMESTAMPTZ NOT NULL,
  quantum_expires_at TIMESTAMPTZ NOT NULL,
  acquired_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  renewed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  pausing_started_at TIMESTAMPTZ,
  released_at TIMESTAMPTZ,
  release_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS copilot_scheduler_one_slot_owner_idx
  ON copilot_scheduler.scheduling_leases (slot_key)
  WHERE state IN ('active', 'releasing');
CREATE UNIQUE INDEX IF NOT EXISTS copilot_scheduler_one_copilot_lease_idx
  ON copilot_scheduler.scheduling_leases (copilot_id)
  WHERE state IN ('active', 'releasing');
CREATE INDEX IF NOT EXISTS copilot_scheduler_lease_expiry_idx
  ON copilot_scheduler.scheduling_leases (state, lease_expires_at);
CREATE INDEX IF NOT EXISTS copilot_scheduler_lease_quantum_idx
  ON copilot_scheduler.scheduling_leases (state, quantum_expires_at);

CREATE TABLE IF NOT EXISTS copilot_scheduler.scheduler_leader (
  name TEXT PRIMARY KEY,
  owner_id TEXT NOT NULL,
  lease_token UUID NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.operation_leases (
  lease_key TEXT PRIMARY KEY,
  owner_id TEXT NOT NULL,
  lease_token UUID NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.copilot_pipeline_stages (
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  stage TEXT NOT NULL CHECK (stage IN (
    'geographic', 'search_plan', 'coverage', 'deduplication', 'extraction'
  )),
  status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
    'pending', 'waiting_for_dependencies', 'running', 'paused', 'draining',
    'completed', 'completed_with_anomalies', 'blocked', 'failed'
  )),
  external_id TEXT,
  checkpoint JSONB NOT NULL DEFAULT '{}'::jsonb,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error JSONB,
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (copilot_id, stage)
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.external_jobs (
  external_job_id BIGSERIAL PRIMARY KEY,
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  stage TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN (
    'm01.geographic_job', 'm01.city_lookup', 'm03.plan', 'm04.execution',
    'm05.coverage', 'm06.dedup_job', 'm07.extraction_job'
  )),
  external_id TEXT,
  request_key TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'requested' CHECK (status IN (
    'requested', 'running', 'paused', 'completed', 'failed', 'cancelled', 'blocked', 'ambiguous'
  )),
  request_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  result JSONB NOT NULL DEFAULT '{}'::jsonb,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error JSONB,
  correlation_id UUID,
  last_polled_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ,
  UNIQUE (copilot_id, request_key)
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_external_jobs_active_idx
  ON copilot_scheduler.external_jobs (kind, status, updated_at);
CREATE INDEX IF NOT EXISTS copilot_scheduler_external_jobs_copilot_idx
  ON copilot_scheduler.external_jobs (copilot_id, stage, created_at DESC);

CREATE TABLE IF NOT EXISTS copilot_scheduler.copilot_business_members (
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  business_id UUID NOT NULL,
  status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'inactive')),
  source_plan_id UUID,
  source_coverage_id UUID,
  canonical_name TEXT,
  country_code TEXT,
  city TEXT,
  website_url TEXT,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (copilot_id, business_id)
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_business_members_business_idx
  ON copilot_scheduler.copilot_business_members (business_id);

CREATE TABLE IF NOT EXISTS copilot_scheduler.copilot_lead_members (
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  business_id UUID NOT NULL,
  email_id UUID NOT NULL,
  email TEXT NOT NULL,
  company_name TEXT,
  website_url TEXT,
  source_url TEXT,
  validation_status TEXT,
  association_status TEXT,
  quality_score DOUBLE PRECISION NOT NULL DEFAULT 0,
  is_preferred BOOLEAN NOT NULL DEFAULT TRUE,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (copilot_id, business_id, email_id)
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_lead_members_copilot_idx
  ON copilot_scheduler.copilot_lead_members (copilot_id, quality_score DESC);

CREATE TABLE IF NOT EXISTS copilot_scheduler.checkpoints (
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  checkpoint_key TEXT NOT NULL,
  cursor JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (copilot_id, checkpoint_key)
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.retry_state (
  operation_key TEXT PRIMARY KEY,
  copilot_id TEXT,
  stage TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_attempt_at TIMESTAMPTZ,
  status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
    'pending', 'retrying', 'resolved', 'exhausted'
  )),
  last_error JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.blocking_conditions (
  condition_id BIGSERIAL PRIMARY KEY,
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  code TEXT NOT NULL,
  message TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  active BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_blocking_active_idx
  ON copilot_scheduler.blocking_conditions (copilot_id, active);

CREATE TABLE IF NOT EXISTS copilot_scheduler.state_transitions (
  transition_id BIGSERIAL PRIMARY KEY,
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  from_state TEXT,
  to_state TEXT NOT NULL,
  reason TEXT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_transitions_copilot_idx
  ON copilot_scheduler.state_transitions (copilot_id, created_at);

CREATE TABLE IF NOT EXISTS copilot_scheduler.copilot_events (
  event_id BIGSERIAL PRIMARY KEY,
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  event_type TEXT NOT NULL,
  stage TEXT,
  message TEXT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_events_copilot_idx
  ON copilot_scheduler.copilot_events (copilot_id, event_id DESC);

CREATE TABLE IF NOT EXISTS copilot_scheduler.anomalies (
  anomaly_id BIGSERIAL PRIMARY KEY,
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  stage TEXT,
  code TEXT NOT NULL,
  message TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_anomalies_copilot_idx
  ON copilot_scheduler.anomalies (copilot_id, anomaly_id DESC);

CREATE TABLE IF NOT EXISTS copilot_scheduler.outbox_events (
  event_id UUID PRIMARY KEY,
  event_type TEXT NOT NULL,
  routing_key TEXT NOT NULL,
  aggregate_id TEXT,
  copilot_id TEXT,
  stage TEXT,
  correlation_id UUID,
  schema_version INTEGER NOT NULL DEFAULT 1,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_outbox_unpublished_idx
  ON copilot_scheduler.outbox_events (created_at)
  WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS copilot_scheduler.processed_messages (
  message_id UUID PRIMARY KEY,
  routing_key TEXT,
  copilot_id TEXT,
  handler TEXT,
  outcome TEXT NOT NULL DEFAULT 'processed',
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS copilot_scheduler.scheduler_counters (
  name TEXT PRIMARY KEY,
  value BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_retry_due_idx
  ON copilot_scheduler.retry_state (status, next_attempt_at);
